
#pragma once

#include <cstdint>
#include <cstring>
#include <pthread.h>
#include "utils.h"
#include <arpa/inet.h>

/* Maximum segment size, change as you see fit */
#define MAX_DATA_SIZE 512

/* Every segment (data and control) carries a 4-byte CRC32 trailer so that
 * bit-corruption introduced on the link (netem corrupt) can be detected and
 * the packet dropped — turning corruption into a plain loss that the existing
 * retransmit/ACK machinery already recovers from. */
#define POLI_CSUM_SIZE 4
#define MAX_SEGMENT_SIZE (MAX_DATA_SIZE + sizeof(poli_tcp_data_hdr) + POLI_CSUM_SIZE)

/* Bit-by-bit CRC32 (poly 0xEDB88320). Fine for our tiny segments and catches
 * every single-bit flip, which is exactly what netem corrupt produces. */
static inline uint32_t poli_csum(const void *data, size_t len)
{
    const uint8_t *p = (const uint8_t *)data;
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; i++) {
        crc ^= p[i];
        for (int k = 0; k < 8; k++)
            crc = (crc >> 1) ^ ((crc & 1u) ? 0xEDB88320u : 0u);
    }
    return ~crc;
}

/* Append the CRC32 of the first `paylen` bytes right after them. The buffer
 * must have room for paylen + POLI_CSUM_SIZE bytes. Returns the total length
 * to put on the wire. */
static inline size_t poli_csum_put(uint8_t *p, size_t paylen)
{
    uint32_t c = poli_csum(p, paylen);
    memcpy(p + paylen, &c, POLI_CSUM_SIZE);
    return paylen + POLI_CSUM_SIZE;
}

/* Verify a received datagram of `n` bytes. On success returns the payload
 * length (n - trailer); on failure (too short or CRC mismatch) returns -1. */
static inline int poli_csum_check(const uint8_t *p, int n)
{
    if (n < (int)POLI_CSUM_SIZE) return -1;
    int paylen = n - (int)POLI_CSUM_SIZE;
    uint32_t want = poli_csum(p, paylen), got;
    memcpy(&got, p + paylen, POLI_CSUM_SIZE);
    return (want == got) ? paylen : -1;
}

#define MAX_CONNECTIONS 32

/* Protocol control block. Used track different parameters about a connection. 
 * Will need to be extenden to solve the homework with other parameters such as
 * last_ack or status depending on how you implement your protocol. */
struct connection {
    /* common window for both the sender and receiver. */
    /* list window: A window representation */
    int sockfd; /* socket used for this connection */
    int conn_id; /* connection identifier */
    struct sockaddr_in servaddr; /* used to identify the destination */
    pthread_mutex_t con_lock; /* Used for syncronization with the handler thread and read/send calls.*/

    /* TODO. Parameters used only by the sender */
    int max_window_seq; /* Used to store the max number of packets that can be inflight, since we can
                           have many more packets in our window */

    /* TODO. Parameters used only by the client */
};

/* ########## API that we expose to the application ########### */

/* Equivalent of listen. Ran by the server to waits for a connection from a
 * client. Returns a connection id. Blocking untill it receives a connection
 * request */
int wait4connect(uint32_t ip, uint16_t port);
/* Equivalent of connect. Used by the client to connect to a server. */
int setup_connection(uint32_t ip, uint16_t port);
/* Equivalent to recv. Blocking if there is no data to be written in buffer */
int recv_data(int connectionid, char *buffer, int len);
/* Equivalent to send. Used by the client to send a stream of bytes as segments */
int send_data(int conn_id, char *buffer, int len);
/* Used to initialize your protocol on the receiver side. */
void init_receiver(int recv_buffer_bytes);
/* Used to initialize your protocol on the sender side */
void init_sender(int speed, int delay);

/* ######### Internal API used by sender and receiver ########### */
int recv_message_or_timeout(char *buff, size_t len, int *conn_id);

/* Shared global state lock. Protects the cons map, data_fds/timer_fds arrays,
 * fdmax, and conn_id_by_fd_idx. Acquire before any per-connection con_lock. */
extern pthread_mutex_t state_mu;
extern int conn_id_by_fd_idx[MAX_CONNECTIONS];
