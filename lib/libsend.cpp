#include <pthread.h>
#include <cstdlib>
#include <cstring>
#include <cstdio>
#include <cmath>
#include <cstdint>
#include <cassert>
#include <map>
#include <deque>
#include <vector>
#include <atomic>
#include <algorithm>
#include <unistd.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>

#include "lib.h"
#include "utils.h"
#include "protocol.h"

using namespace std;

/* Segment types used over the wire. The numeric values are arbitrary; both
 * sides just have to agree. SYN/SYN-ACK/ACK = handshake, DATA = payload. */
enum {
    PKT_SYN     = 1,
    PKT_SYN_ACK = 2,
    PKT_ACK     = 3,
    PKT_DATA    = 4,
};

/* A unit kept in the in-flight queue: we hang on to the payload so we can
 * retransmit straight from here without revisiting the user buffer. */
struct inflight_seg {
    uint16_t seq;
    uint16_t len;
    struct timespec t_sent;
    bool resent;                 // skip RTT sample when this gets ACKed (Karn)
    uint8_t data[MAX_DATA_SIZE];
};

struct sender_ctx {
    /* Path properties (passed via init_sender). */
    int speed_mbps;
    int delay_ms;

    /* Sliding-window bookkeeping. Segments are addressed in units, not bytes. */
    uint16_t next_seq;           // next seq to label
    uint16_t send_base;          // oldest still-unacked
    uint16_t adv_win;            // last window advertised by the receiver (segs)
    uint16_t cwnd;               // our cap on outstanding segments

    /* Fast-retransmit machinery. */
    uint16_t last_ack;
    int dup_acks;
    /* Suppress repeated FRs while we wait for the recovery ACK that moves
     * send_base; otherwise a window full of OoO arrivals will trigger us
     * to retransmit the same segment a dozen times. */
    uint16_t fr_at;
    bool     fr_pending;

    deque<inflight_seg> wire;    // ordered by seq, send_base at front

    /* Bytes the application has handed us, awaiting segmentation. */
    vector<uint8_t> outbuf;
    size_t outbuf_cap;
    pthread_cond_t outbuf_drained;

    /* Adaptive RTO. */
    double srtt;
    double rttvar;
    double rto;
    bool rtt_seeded;
};

std::map<int, struct connection *> cons;
static std::map<int, sender_ctx *> sxs;

/* See the matching note in librecv.cpp: the sender_handler thread is never
 * joined, so at process exit the global cons/sxs maps can be destroyed out
 * from under it -> heap-use-after-free. Stop and join it before teardown.
 * This object is defined after the maps, so it is destroyed before them. */
static std::atomic<bool> g_send_stop{false};
static pthread_t         g_send_tid;
static bool              g_send_started = false;

static struct SendShutdown {
    ~SendShutdown() {
        g_send_stop = true;
        if (g_send_started) pthread_join(g_send_tid, NULL);
    }
} g_send_shutdown;

struct pollfd data_fds[MAX_CONNECTIONS];
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

static int   g_speed = 8;
static int   g_delay = 2;


static inline double now_ms()
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000.0 + t.tv_nsec / 1e6;
}

static inline double since_ms(const struct timespec &t0)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (t.tv_sec - t0.tv_sec) * 1000.0 + (t.tv_nsec - t0.tv_nsec) / 1e6;
}

static void wire_send(struct connection *con, inflight_seg &w)
{
    uint8_t buf[MAX_SEGMENT_SIZE];
    poli_tcp_data_hdr *h = (poli_tcp_data_hdr *)buf;
    h->protocol_id = POLI_PROTOCOL_ID;
    h->conn_id     = (uint8_t)con->conn_id;
    h->type        = PKT_DATA;
    h->seq_num     = htons(w.seq);
    h->len         = htons(w.len);
    memcpy(buf + sizeof(*h), w.data, w.len);

    size_t total = poli_csum_put(buf, sizeof(*h) + w.len);
    sendto(con->sockfd, buf, total, 0,
           (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
    clock_gettime(CLOCK_MONOTONIC, &w.t_sent);
}

static void send_ctrl(int fd, struct sockaddr_in *dst, uint8_t conn_id,
                      uint8_t type, uint16_t ack, uint16_t win)
{
    uint8_t buf[sizeof(poli_tcp_ctrl_hdr) + POLI_CSUM_SIZE];
    poli_tcp_ctrl_hdr *h = (poli_tcp_ctrl_hdr *)buf;
    h->protocol_id = POLI_PROTOCOL_ID;
    h->conn_id     = conn_id;
    h->type        = type;
    h->ack_num     = htons(ack);
    h->recv_window = htons(win);
    size_t total = poli_csum_put(buf, sizeof(*h));
    sendto(fd, buf, total, 0, (struct sockaddr *)dst, sizeof(*dst));
}

/* Jacobson/Karn: keep an EWMA of RTT and its variance, RTO follows. */
static void rtt_update(sender_ctx *sx, double sample)
{
    if (!sx->rtt_seeded) {
        sx->srtt = sample;
        sx->rttvar = sample / 2.0;
        sx->rtt_seeded = true;
    } else {
        double diff = sx->srtt - sample;
        if (diff < 0) diff = -diff;
        sx->rttvar = 0.75 * sx->rttvar + 0.25 * diff;
        sx->srtt   = 0.875 * sx->srtt  + 0.125 * sample;
    }
    sx->rto = sx->srtt + 4.0 * sx->rttvar;
    if (sx->rto < 20.0)  sx->rto = 20.0;   // floor: don't thrash
    if (sx->rto > 800.0) sx->rto = 800.0;  // ceiling
}

/* Pull bytes off the user buffer and put them on the wire while the window
 * still has room. Caller holds con->con_lock. */
static void try_push(struct connection *con, sender_ctx *sx)
{
    int peer = sx->adv_win ? sx->adv_win : 1;
    int cap = min<int>(sx->cwnd, peer);

    while ((int)sx->wire.size() < cap && !sx->outbuf.empty()) {
        inflight_seg w;
        w.seq = sx->next_seq;
        w.len = (uint16_t)min<size_t>(MAX_DATA_SIZE, sx->outbuf.size());
        memcpy(w.data, sx->outbuf.data(), w.len);
        sx->outbuf.erase(sx->outbuf.begin(), sx->outbuf.begin() + w.len);
        w.resent = false;
        wire_send(con, w);
        sx->wire.push_back(w);
        sx->next_seq++;
    }

    pthread_cond_broadcast(&sx->outbuf_drained);
}

static void absorb_ack(struct connection *con, sender_ctx *sx, char *seg, int n)
{
    (void)con;
    /* Reject anything whose CRC32 trailer doesn't check out: a corrupted ACK
     * could otherwise jump send_base forward and permanently drop un-acked
     * data. A dropped ACK just looks like loss, which we already tolerate. */
    n = poli_csum_check((const uint8_t *)seg, n);
    if (n < (int)sizeof(poli_tcp_ctrl_hdr)) return;
    poli_tcp_ctrl_hdr *h = (poli_tcp_ctrl_hdr *)seg;
    if (h->protocol_id != POLI_PROTOCOL_ID) return;
    /* SYN-ACK retransmits from the server can land here too; ignore them so
     * we don't spuriously fast-retransmit on a phantom dup-ACK of 0. */
    if (h->type != PKT_ACK) return;

    if (!sx) return;

    uint16_t ack = ntohs(h->ack_num);
    uint16_t win = ntohs(h->recv_window);

    /* Cumulative ACK semantics: ack = next-expected-seq. So everything with
     * seq < ack is now acknowledged. Reordered ACKs older than send_base
     * are silently dropped; an ACK exactly at send_base counts as a
     * duplicate. */
    if ((int16_t)(ack - sx->send_base) > 0) {
        while (!sx->wire.empty() && (int16_t)(sx->wire.front().seq - ack) < 0) {
            inflight_seg &w = sx->wire.front();
            if (!w.resent)
                rtt_update(sx, since_ms(w.t_sent));
            sx->wire.pop_front();
        }
        sx->send_base  = ack;
        sx->last_ack   = ack;
        sx->dup_acks   = 0;
        sx->fr_pending = false;
        sx->adv_win    = win;
        /* Refresh RTO from current smoothed RTT — undoes any earlier backoff. */
        if (sx->rtt_seeded) {
            double r = sx->srtt + 4.0 * sx->rttvar;
            if (r < 20.0)  r = 20.0;
            if (r > 800.0) r = 800.0;
            sx->rto = r;
        }
    } else if (ack == sx->send_base) {
        sx->adv_win = win;
        sx->dup_acks++;
        if (sx->dup_acks == 3 && !sx->wire.empty() && !sx->fr_pending) {
            // The duplicate-ACK signal: head segment is presumed lost.
            sx->wire.front().resent = true;
            wire_send(con, sx->wire.front());
            sx->fr_at      = sx->send_base;
            sx->fr_pending = true;
        }
    }
    /* else: stale ACK from a reorder, ignore (including its window value) */
}

/* Walk the head of the in-flight queue. When the head times out we presume
 * the gap may include other in-flight segments too (multi-loss within a
 * window) — fast-retransmit only ever rescues the first loss, so we lean
 * on RTO to bulk-resend everything still in flight. This is the Go-Back-N
 * fallback for cases the SR machinery can't unblock on its own. */
static void check_rto(struct connection *con, sender_ctx *sx)
{
    if (sx->wire.empty()) return;

    inflight_seg &head = sx->wire.front();
    if (since_ms(head.t_sent) <= sx->rto) return;

    for (auto &seg : sx->wire) {
        seg.resent = true;
        wire_send(con, seg);
    }
    /* Gentle backoff: keep RTO inside a sensible band, since aggressive
     * doubling on a noisy link just stretches recovery further. */
    sx->rto = min(sx->rto * 1.5, 200.0);
    sx->fr_pending = false;
}

int send_data(int conn_id, char *buffer, int len)
{
    pthread_mutex_lock(&state_mu);
    struct connection *con = cons[conn_id];
    sender_ctx        *sx  = sxs[conn_id];
    pthread_mutex_unlock(&state_mu);

    pthread_mutex_lock(&con->con_lock);

    while (sx->outbuf.size() >= sx->outbuf_cap) {
        pthread_cond_wait(&sx->outbuf_drained, &con->con_lock);
    }

    size_t room = sx->outbuf_cap - sx->outbuf.size();
    size_t n    = min<size_t>(len, room);
    sx->outbuf.insert(sx->outbuf.end(),
                      (uint8_t *)buffer, (uint8_t *)buffer + n);

    /* Don't wait for the handler tick to kick this off. */
    try_push(con, sx);

    pthread_mutex_unlock(&con->con_lock);
    return (int)n;
}

void *sender_handler(void *arg)
{
    (void)arg;
    char buf[MAX_SEGMENT_SIZE];

    while (!g_send_stop) {
        /* Snapshot the live (conn_id -> {con, sx}) set under state_mu so the
         * iteration that follows can't race with setup_connection. */
        pthread_mutex_lock(&state_mu);
        if (cons.empty()) {
            pthread_mutex_unlock(&state_mu);
            usleep(1000);
            continue;
        }
        vector<pair<int, pair<struct connection *, sender_ctx *>>> snap;
        snap.reserve(cons.size());
        for (auto &kv : cons) {
            auto sit = sxs.find(kv.first);
            sender_ctx *sx = (sit != sxs.end()) ? sit->second : NULL;
            snap.push_back({kv.first, {kv.second, sx}});
        }
        pthread_mutex_unlock(&state_mu);

        int conn_id = -1;
        int res = recv_message_or_timeout(buf, MAX_SEGMENT_SIZE, &conn_id);

        for (auto &item : snap) {
            int cid                  = item.first;
            struct connection *con   = item.second.first;
            sender_ctx        *sx    = item.second.second;
            if (!con || !sx) continue;

            pthread_mutex_lock(&con->con_lock);

            if (res > 0 && cid == conn_id)
                absorb_ack(con, sx, buf, res);

            try_push(con, sx);
            check_rto(con, sx);

            pthread_mutex_unlock(&con->con_lock);
        }

        /* Nothing happening — yield a tiny slice so we don't hog a core. */
        if (res == -14) usleep(200);
    }
    return NULL;
}

int setup_connection(uint32_t ip, uint16_t port)
{
    int sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(sockfd >= 0);

    struct sockaddr_in srv;
    memset(&srv, 0, sizeof(srv));
    srv.sin_family      = AF_INET;
    srv.sin_port        = port;       // already in network byte order
    srv.sin_addr.s_addr = ip;

    /* Short receive timeout so we can retransmit the SYN if it gets eaten. */
    struct timeval tv;
    tv.tv_sec  = 0;
    tv.tv_usec = 200 * 1000;
    setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    int     conn_id   = -1;
    uint16_t data_port = 0;
    uint16_t adv_win0  = 1;

    /* Three-way handshake, sender side. We retry indefinitely: under heavy
     * loss/corruption a bounded retry budget can be exhausted by an unlucky
     * run of dropped SYN/SYN-ACKs, and a client that gives up would abort and
     * permanently stall the (blocking, round-robin) multi-client server. The
     * client process is meant to live until the transfer is killed, so looping
     * until the handshake completes is safe and strictly more robust. */
    while (conn_id < 0) {
        send_ctrl(sockfd, &srv, 0, PKT_SYN, 0, 0);

        uint8_t rbuf[MAX_SEGMENT_SIZE];
        struct sockaddr_in from;
        socklen_t flen = sizeof(from);
        int n = recvfrom(sockfd, rbuf, sizeof(rbuf), 0,
                         (struct sockaddr *)&from, &flen);
        /* Drop corrupted SYN-ACKs (bad conn_id / data port would be fatal). */
        n = poli_csum_check(rbuf, n);
        if (n < (int)(sizeof(poli_tcp_ctrl_hdr) + 2)) continue;

        poli_tcp_ctrl_hdr *h = (poli_tcp_ctrl_hdr *)rbuf;
        if (h->protocol_id != POLI_PROTOCOL_ID) continue;
        if (h->type != PKT_SYN_ACK)             continue;

        conn_id  = h->conn_id;
        adv_win0 = ntohs(h->recv_window);
        memcpy(&data_port, rbuf + sizeof(*h), 2);  // already net-order
        break;
    }

    /* From now on the conversation moves to the per-connection data port. */
    srv.sin_port = data_port;

    /* Final ACK; the server treats arrival of either this or our first data
     * segment as proof the handshake completed. */
    send_ctrl(sockfd, &srv, conn_id, PKT_ACK, 0, 0);

   /* Drop the SO_RCVTIMEO so the data path can block in the poll(). */
    tv.tv_sec = 0; tv.tv_usec = 0;
    setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    struct connection *con = (struct connection *)calloc(1, sizeof(*con));
    con->sockfd   = sockfd;
    con->conn_id  = conn_id;
    con->servaddr = srv;
    pthread_mutex_init(&con->con_lock, NULL);

    sender_ctx *sx = new sender_ctx();
    sx->speed_mbps = g_speed;
    sx->delay_ms   = g_delay;
    sx->next_seq   = 0;
    sx->send_base  = 0;
    sx->last_ack   = 0;
    sx->dup_acks   = 0;
    sx->fr_at      = 0;
    sx->fr_pending = false;
    sx->adv_win    = adv_win0;
    sx->outbuf_cap = 256 * 1024;
    sx->rtt_seeded = false;
    sx->srtt       = 0;
    sx->rttvar     = 0;
    /* Bootstrap RTO from the link delay we were told about. */
    sx->rto        = (g_delay > 0 ? g_delay * 8.0 : 80.0);
    pthread_cond_init(&sx->outbuf_drained, NULL);

    /* Initial cwnd from BDP. bandwidth * RTT, in segments. */
    double rtt_ms = (g_delay > 0 ? g_delay * 2.0 : 4.0);
    double bdp_bytes = (g_speed * 125.0) * rtt_ms;          // 1 Mb/s = 125 B/ms
    int    bdp_segs  = (int)(bdp_bytes / MAX_DATA_SIZE) + 1;
    sx->cwnd = (uint16_t)max(8, bdp_segs * 4);

    /* Publish the new connection in one atomic update of the shared state
     * so the sender_handler can't see half-constructed entries. */
    pthread_mutex_lock(&state_mu);
    data_fds[fdmax].fd     = sockfd;
    data_fds[fdmax].events = POLLIN;
    timer_fds[fdmax].fd    = timerfd_create(CLOCK_MONOTONIC, 0);
    timer_fds[fdmax].events = POLLIN;
    struct itimerspec spec;
    /* 5 ms heartbeat. The handler busy-polls anyway, this is here mostly to
     * keep the timer fd well-formed. */
    spec.it_value.tv_sec     = 0;
    spec.it_value.tv_nsec    = 5 * 1000 * 1000;
    spec.it_interval.tv_sec  = 0;
    spec.it_interval.tv_nsec = 5 * 1000 * 1000;
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);
    conn_id_by_fd_idx[fdmax] = conn_id;
    fdmax++;

    cons[conn_id] = con;
    sxs[conn_id]  = sx;
    pthread_mutex_unlock(&state_mu);

    DEBUG_PRINT("Connection established (id=%d, data port %u)\n",
                conn_id, ntohs(data_port));
    return conn_id;
}

void init_sender(int speed, int delay)
{
    g_speed = speed;
    g_delay = delay;

    int rc = pthread_create(&g_send_tid, NULL, sender_handler, NULL);
    assert(rc == 0);
    g_send_started = true;
}
