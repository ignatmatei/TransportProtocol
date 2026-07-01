#include <sys/socket.h>
#include <sys/types.h>
#include <sys/timerfd.h>
#include <netinet/ip.h>
#include <stdio.h>
#include <cstdint>
#include "lib.h"
#include <vector>
#include <map>
#include <cstring>
#include <assert.h>
#include <unistd.h>
#include <cstdlib>
#include <pthread.h>
#include <sys/poll.h>
#include <fcntl.h>

using namespace std;

/* Shared global state defined in librecv (server) or libsend (client). */
extern std::map<int, struct connection *> cons;
extern struct pollfd data_fds[MAX_CONNECTIONS];
extern struct pollfd timer_fds[MAX_CONNECTIONS];
extern int fdmax;

/* Sequential id assigned by the library for each registered fd. Read by the
 * receiver/sender handler threads, written under state_mu by the setup paths.
 * Avoids iterating the std::map in the hot poll loop, which would race with
 * concurrent inserts from wait4connect/setup_connection. */
int conn_id_by_fd_idx[MAX_CONNECTIONS];

/* Protects cons, data_fds, timer_fds, fdmax, conn_id_by_fd_idx across the
 * setup paths and the handler threads. Always acquire before any per-
 * connection con_lock; never the reverse. */
pthread_mutex_t state_mu = PTHREAD_MUTEX_INITIALIZER;

int recv_message_or_timeout(char *buff, size_t len, int *conn_id)
{
    int ret, i;

    /* Take a snapshot of the fd table so we can poll/iterate without racing
     * with a concurrent insert. fdmax only grows, but we want a consistent
     * view of conn_id_by_fd_idx[i] alongside data_fds[i]/timer_fds[i]. */
    pthread_mutex_lock(&state_mu);
    int n = fdmax;
    struct pollfd dfds[MAX_CONNECTIONS];
    struct pollfd tfds[MAX_CONNECTIONS];
    int cid_by_idx[MAX_CONNECTIONS];
    for (i = 0; i < n; i++) {
        dfds[i] = data_fds[i];
        tfds[i] = timer_fds[i];
        cid_by_idx[i] = conn_id_by_fd_idx[i];
    }
    pthread_mutex_unlock(&state_mu);

    /* We check if data is available on a socket or if a timer has expired */
    ret = poll(dfds, n, 0);
    assert(ret >= 0);
    ret = poll(tfds, n, 0);
    assert(ret >= 0);

    for (i = 0; i < n; i++) {
        /* Data available on a socket */
        if (dfds[i].revents & POLLIN) {

            struct sockaddr_in servaddr;
            socklen_t slen = sizeof(struct sockaddr_in);

            int rn = recvfrom(dfds[i].fd, buff, len, MSG_WAITALL, (struct sockaddr *) &servaddr , &slen);

            *conn_id = cid_by_idx[i];
            return rn;
        }
        /* A timer has expired on a connection */
        if (tfds[i].revents & POLLIN) {

            char dummybuf[8];
            read(tfds[i].fd, dummybuf, 8);

            *conn_id = cid_by_idx[i];
            return -1;
        }
    }

    /* If nothing happened, return -14. */
    return -14;
}
