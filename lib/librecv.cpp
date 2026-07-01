#include <pthread.h>
#include <cstdlib>
#include <cstring>
#include <cstdio>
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

#include "lib.h"
#include "utils.h"
#include "protocol.h"

using namespace std;

enum {
    PKT_SYN     = 1,
    PKT_SYN_ACK = 2,
    PKT_ACK     = 3,
    PKT_DATA    = 4,
};

struct recv_ctx {
    /* Linear, in-order bytes ready to be handed back to the app. */
    deque<uint8_t> appbuf;
    int appbuf_cap;
    pthread_cond_t app_ready;

    /* Out-of-order payloads we buffer until the gap fills. */
    map<uint16_t, vector<uint8_t>> ooo;
    int ooo_bytes;

    /* Next in-order segment number we expect to see. */
    uint16_t expected_seq;

    /* Cached so we can reissue the SYN-ACK on a duplicate SYN. */
    uint16_t my_data_port;       // net-order
    uint8_t  my_conn_id;
};

/* Carry a SYN from the handler thread to whatever wait4connect() runs next. */
struct pending_syn {
    struct sockaddr_in peer;
};

std::map<int, struct connection *> cons;
static std::map<int, recv_ctx *> rxs;

/* The receiver_handler thread runs an infinite loop and is never joined by the
 * application (server.cpp just returns from main once the transfer is done).
 * At process exit the C++ runtime destroys the global cons/rxs/pending/
 * seen_peers containers while this thread is still reading them in its poll
 * loop -> heap-use-after-free. It happens to be harmless on some libc/kernel
 * combos but follows a garbage connection* and crashes/hangs on others, which
 * is why it only shows up "remotely". Stop and join the thread BEFORE those
 * globals are torn down: this object is constructed after them, so by reverse
 * static-destruction order its destructor runs first. */
static std::atomic<bool> g_recv_stop{false};
static pthread_t         g_recv_tid;
static bool              g_recv_started = false;

static struct RecvShutdown {
    ~RecvShutdown() {
        g_recv_stop = true;
        if (g_recv_started) pthread_join(g_recv_tid, NULL);
    }
} g_recv_shutdown;

struct pollfd data_fds[MAX_CONNECTIONS];
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

static int  listen_sock      = -1;
static int  next_conn_id     = 0;
static int  g_recv_buf_bytes = 9 * 1024;

static pthread_mutex_t pending_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  pending_cv   = PTHREAD_COND_INITIALIZER;
static deque<pending_syn> pending;
/* Every peer we have ever queued for accept. A SYN is enqueued at most once
 * per peer for its whole lifetime — this closes the window between popping a
 * SYN off `pending` and publishing the connection in `cons`, during which the
 * peer is in neither structure and a retransmitted SYN would otherwise be
 * treated as new and enqueued again. A duplicate enqueue creates a phantom
 * connection that never receives data, which (with the server's blocking
 * round-robin reads) hangs the whole multi-client transfer. */
static deque<struct sockaddr_in> seen_peers;

static void send_ctrl(int fd, struct sockaddr_in *dst, uint8_t conn_id,
                      uint8_t type, uint16_t ack, uint16_t win,
                      const void *extra, size_t elen)
{
    uint8_t buf[MAX_SEGMENT_SIZE];
    poli_tcp_ctrl_hdr *h = (poli_tcp_ctrl_hdr *)buf;
    h->protocol_id = POLI_PROTOCOL_ID;
    h->conn_id     = conn_id;
    h->type        = type;
    h->ack_num     = htons(ack);
    h->recv_window = htons(win);
    if (elen) memcpy(buf + sizeof(*h), extra, elen);
    size_t total = poli_csum_put(buf, sizeof(*h) + elen);
    sendto(fd, buf, total, 0,
           (struct sockaddr *)dst, sizeof(*dst));
}

static uint16_t advertised_window(recv_ctx *rx)
{
    int used = (int)rx->appbuf.size() + rx->ooo_bytes;
    int free_bytes = rx->appbuf_cap - used;
    if (free_bytes < 0) free_bytes = 0;
    int segs = free_bytes / MAX_DATA_SIZE;
    if (segs < 0) segs = 0;
    return (uint16_t)segs;
}

/* Resend the SYN-ACK using a snapshot captured under state_mu. */
static void resend_synack(struct connection *con, recv_ctx *rx)
{
    if (!rx || !con) return;
    send_ctrl(listen_sock, &con->servaddr,
              rx->my_conn_id, PKT_SYN_ACK,
              0, advertised_window(rx),
              &rx->my_data_port, 2);
}

static bool same_peer(const struct sockaddr_in *a, const struct sockaddr_in *b)
{
    return a->sin_addr.s_addr == b->sin_addr.s_addr
        && a->sin_port        == b->sin_port;
}

/* Drop the segment into the receive pipeline. Caller holds con->con_lock. */
static void take_data(struct connection *con, recv_ctx *rx, uint8_t *seg, int n)
{
    /* Verify the CRC32 trailer first; a corrupted payload or len field would
     * otherwise be delivered to the application as-is. Drop on mismatch and
     * let the sender retransmit (no ACK is sent, so it looks like loss). */
    n = poli_csum_check(seg, n);
    if (n < (int)sizeof(poli_tcp_data_hdr)) return;
    poli_tcp_data_hdr *h = (poli_tcp_data_hdr *)seg;
    if (h->protocol_id != POLI_PROTOCOL_ID) return;
    if (h->type != PKT_DATA)                return;

    if (!rx) return;

    uint16_t seq = ntohs(h->seq_num);
    uint16_t len = ntohs(h->len);
    if (n < (int)(sizeof(*h) + len)) return;     // truncated, drop

    uint8_t *payload = seg + sizeof(*h);

    if (seq == rx->expected_seq) {
        /* In order: append to the app buffer, then drain anything from the
         * OoO map that just became contiguous. */
        for (int i = 0; i < len; i++) rx->appbuf.push_back(payload[i]);
        rx->expected_seq++;

        auto it = rx->ooo.find(rx->expected_seq);
        while (it != rx->ooo.end()) {
            for (uint8_t b : it->second) rx->appbuf.push_back(b);
            rx->ooo_bytes -= (int)it->second.size();
            rx->ooo.erase(it);
            rx->expected_seq++;
            it = rx->ooo.find(rx->expected_seq);
        }
        pthread_cond_broadcast(&rx->app_ready);
    } else if ((int16_t)(seq - rx->expected_seq) > 0) {
        /* Ahead of where we are: hold on to it if there's room and we
         * haven't already stashed it. */
        if (!rx->ooo.count(seq) &&
            rx->ooo_bytes + len + (int)rx->appbuf.size() <= rx->appbuf_cap) {
            rx->ooo[seq] = vector<uint8_t>(payload, payload + len);
            rx->ooo_bytes += len;
        }
    }
    /* Anything below expected_seq is a duplicate we already delivered; we
     * still ACK so the sender unsticks. */

    send_ctrl(con->sockfd, &con->servaddr,
              rx->my_conn_id, PKT_ACK,
              rx->expected_seq, advertised_window(rx),
              NULL, 0);
}

static void handle_listen_syn(uint8_t *buf, int n, struct sockaddr_in *peer)
{
    /* Drop corrupted SYNs so we don't act on a garbled handshake. */
    n = poli_csum_check(buf, n);
    if (n < (int)sizeof(poli_tcp_ctrl_hdr)) return;
    poli_tcp_ctrl_hdr *h = (poli_tcp_ctrl_hdr *)buf;
    if (h->protocol_id != POLI_PROTOCOL_ID) return;
    if (h->type != PKT_SYN)                 return;

    /* Already established? Take a snapshot under state_mu so we can resend
     * the SYN-ACK without holding the global lock during sendto. */
    pthread_mutex_lock(&state_mu);
    struct connection *match_con = NULL;
    recv_ctx           *match_rx  = NULL;
    for (auto &kv : cons) {
        if (same_peer(&kv.second->servaddr, peer)) {
            match_con = kv.second;
            match_rx  = rxs[kv.first];
            break;
        }
    }
    pthread_mutex_unlock(&state_mu);

    if (match_con) {
        pthread_mutex_lock(&match_con->con_lock);
        resend_synack(match_con, match_rx);
        pthread_mutex_unlock(&match_con->con_lock);
        return;
    }

    /* Not established yet. Enqueue this peer only if we have never seen it
     * before — `seen_peers` covers the pending queue AND the in-flight accept
     * window (popped but not yet in `cons`), so a retransmitted SYN can never
     * spawn a duplicate connection. Once established, the `cons` check above
     * takes over and re-sends the SYN-ACK. */
    pthread_mutex_lock(&pending_lock);
    for (auto &sp : seen_peers) {
        if (same_peer(&sp, peer)) {
            pthread_mutex_unlock(&pending_lock);
            return;
        }
    }
    seen_peers.push_back(*peer);
    pending_syn ps;
    ps.peer = *peer;
    pending.push_back(ps);
    pthread_cond_broadcast(&pending_cv);
    pthread_mutex_unlock(&pending_lock);
}

void *receiver_handler(void *arg)
{
    (void)arg;
    uint8_t buf[MAX_SEGMENT_SIZE];

    while (!g_recv_stop) {
        /* Drain whatever's queued on the listening socket without blocking. */
        pthread_mutex_lock(&state_mu);
        int ls = listen_sock;
        pthread_mutex_unlock(&state_mu);
        if (ls >= 0) {
            struct sockaddr_in peer;
            socklen_t plen = sizeof(peer);
            ssize_t n;
            while ((n = recvfrom(ls, buf, sizeof(buf), MSG_DONTWAIT,
                                 (struct sockaddr *)&peer, &plen)) > 0) {
                handle_listen_syn(buf, (int)n, &peer);
            }
        }

        int conn_id = -1;
        int res = recv_message_or_timeout((char *)buf, MAX_SEGMENT_SIZE, &conn_id);
        if (res == -14) { usleep(200); continue; }
        if (conn_id < 0) continue;

        /* Look up the connection under state_mu so we can never race with
         * an insert in wait4connect. Capture by value, then drop the
         * global lock before grabbing the per-connection lock. */
        pthread_mutex_lock(&state_mu);
        auto cit = cons.find(conn_id);
        struct connection *con = (cit != cons.end()) ? cit->second : NULL;
        auto rit = rxs.find(conn_id);
        recv_ctx *rx = (rit != rxs.end()) ? rit->second : NULL;
        pthread_mutex_unlock(&state_mu);

        if (!con) continue;

        pthread_mutex_lock(&con->con_lock);
        if (res > 0) {
            take_data(con, rx, buf, res);
        }
        pthread_mutex_unlock(&con->con_lock);
    }
    return NULL;
}

int recv_data(int conn_id, char *buffer, int len)
{
    pthread_mutex_lock(&state_mu);
    struct connection *con = cons[conn_id];
    recv_ctx          *rx  = rxs[conn_id];
    pthread_mutex_unlock(&state_mu);

    pthread_mutex_lock(&con->con_lock);
    while (rx->appbuf.empty()) {
        pthread_cond_wait(&rx->app_ready, &con->con_lock);
    }

    int n = (int)min<size_t>(rx->appbuf.size(), (size_t)len);
    for (int i = 0; i < n; i++) {
        buffer[i] = (char)rx->appbuf.front();
        rx->appbuf.pop_front();
    }

    pthread_mutex_unlock(&con->con_lock);
    return n;
}

int wait4connect(uint32_t ip, uint16_t port)
{
    /* First call binds the well-known port. The rest just reuse it. */
    pthread_mutex_lock(&state_mu);
    if (listen_sock < 0) {
        listen_sock = socket(AF_INET, SOCK_DGRAM, 0);
        assert(listen_sock >= 0);

        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family      = AF_INET;
        addr.sin_port        = port;
        addr.sin_addr.s_addr = ip;
        int rc = bind(listen_sock, (struct sockaddr *)&addr, sizeof(addr));
        assert(rc == 0);
    }
    pthread_mutex_unlock(&state_mu);

    /* Wait for a SYN to land in the pending queue. */
    pthread_mutex_lock(&pending_lock);
    while (pending.empty()) {
        pthread_cond_wait(&pending_cv, &pending_lock);
    }
    pending_syn ps = pending.front();
    pending.pop_front();
    pthread_mutex_unlock(&pending_lock);

    /* Spin up a per-connection socket on a kernel-chosen port. */
    int data_sock = socket(AF_INET, SOCK_DGRAM, 0);
    assert(data_sock >= 0);

    struct sockaddr_in da;
    memset(&da, 0, sizeof(da));
    da.sin_family      = AF_INET;
    da.sin_port        = 0;
    da.sin_addr.s_addr = ip;
    int rc = bind(data_sock, (struct sockaddr *)&da, sizeof(da));
    assert(rc == 0);
    socklen_t alen = sizeof(da);
    getsockname(data_sock, (struct sockaddr *)&da, &alen);

    struct connection *con = (struct connection *)calloc(1, sizeof(*con));
    con->sockfd   = data_sock;
    con->servaddr = ps.peer;          // on the receiver side, this is the client
    pthread_mutex_init(&con->con_lock, NULL);

    recv_ctx *rx = new recv_ctx();
    rx->appbuf_cap   = g_recv_buf_bytes;
    rx->ooo_bytes    = 0;
    rx->expected_seq = 0;
    rx->my_data_port = da.sin_port;   // net order
    pthread_cond_init(&rx->app_ready, NULL);

    /* Register everything as a single atomic update of the shared state. */
    pthread_mutex_lock(&state_mu);
    int conn_id    = next_conn_id++;
    con->conn_id   = conn_id;
    rx->my_conn_id = (uint8_t)conn_id;

    cons[conn_id] = con;
    rxs[conn_id]  = rx;

    data_fds[fdmax].fd     = data_sock;
    data_fds[fdmax].events = POLLIN;
    timer_fds[fdmax].fd    = timerfd_create(CLOCK_MONOTONIC, 0);
    timer_fds[fdmax].events = POLLIN;
    struct itimerspec spec;
    spec.it_value.tv_sec     = 0;
    spec.it_value.tv_nsec    = 5 * 1000 * 1000;
    spec.it_interval.tv_sec  = 0;
    spec.it_interval.tv_nsec = 5 * 1000 * 1000;
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);
    conn_id_by_fd_idx[fdmax] = conn_id;
    fdmax++;

    uint16_t win = advertised_window(rx);
    pthread_mutex_unlock(&state_mu);

    /* Tell the client which port to talk to from here on. */
    send_ctrl(listen_sock, &con->servaddr,
              (uint8_t)conn_id, PKT_SYN_ACK,
              0, win,
              &rx->my_data_port, 2);

    DEBUG_PRINT("Accepted conn id=%d data_port=%u\n",
                conn_id, ntohs(da.sin_port));
    return conn_id;
}

void init_receiver(int recv_buffer_bytes)
{
    g_recv_buf_bytes = recv_buffer_bytes;

    int rc = pthread_create(&g_recv_tid, NULL, receiver_handler, NULL);
    assert(rc == 0);
    g_recv_started = true;
}
