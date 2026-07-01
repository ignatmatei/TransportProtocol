# Protocol de transport fiabil peste UDP — descriere detaliata


# 1. Arhitectura generală

Protocolul functioneaza peste UDP si introduce manual mecanismele lipsa din UDP cum ar fi ordonarea pachetelor, retransmisia si flow control.

# 2. Tipuri de pachete

Protocolul defineste patru tipuri de segmente:

```cpp
enum {
    PKT_SYN     = 1,
    PKT_SYN_ACK = 2,
    PKT_ACK     = 3,
    PKT_DATA    = 4,
};
```


# 3. Structura pachetelor


## 3.1 Pachete de control

Header-ul pentru control:

```cpp
struct poli_tcp_ctrl_hdr {
    uint8_t  protocol_id;
    uint8_t  conn_id;
    uint8_t  type;
    uint16_t ack_num;
    uint16_t recv_window;
};
```

### Câmpuri

| Câmp | Rol |
|---|---|
| `protocol_id` | identifică protocolul |
| `conn_id` | identificator conexiune |
| `type` | SYN / ACK / DATA etc |
| `ack_num` | ACK cumulativ |
| `recv_window` | fereastra receptorului |

---

## 3.2 Pachete de date

```cpp
struct poli_tcp_data_hdr {
    uint8_t  protocol_id;
    uint8_t  conn_id;
    uint8_t  type;
    uint16_t seq_num;
    uint16_t len;
};
```
 

# 4. Stabilirea conexiunii (3-way handshake)

Protocolul implementeaza peste protocolul UDP un mecanism de handshake inspirat de cel TCP.

## Pasul 1 — SYN

Clientul trimite:

```text
PKT_SYN
```

```cpp
send_ctrl(sockfd, &srv, 0, PKT_SYN, 0, 0);
```

## Pasul 2 — SYN-ACK

Serverul:

- creeaza socket nou pentru conexiune;
- aloca `conn_id`;
- alege port dedicat;
- raspunde cu `PKT_SYN_ACK`.

```cpp
send_ctrl(listen_sock, &con->servaddr,
          (uint8_t)conn_id,
          PKT_SYN_ACK,
          0,
          win,
          &rx->my_data_port,
          2);
```

## Pasul 3 — ACK final

Clientul trimite ACK final:

```cpp
send_ctrl(sockfd, &srv, conn_id, PKT_ACK, 0, 0);
```

# 5. Numerotarea segmentelor

Protocolul folosește sequence numbers pe segmente, nu pe bytes.

# 6. Sliding Window

Senderul păstrează:

```cpp
uint16_t send_base;
uint16_t next_seq;
```

| Variabilă | Rol |
|---|---|
| `send_base` | primul segment neconfirmat |
| `next_seq` | următorul seq disponibil |

Limitarea ferestrei:

```cpp
cap = min(cwnd, adv_win)
```

---

# 7. Control de flux

Receiverul anunță cat buffer liber mai are.

```cpp
free_bytes = appbuf_cap - used
segs = free_bytes / MAX_DATA_SIZE
```

Valoarea este trimisa prin:

```cpp
recv_window
```

---

# 8. Buffering Out-of-Order

Segmentele out-of-order sunt salvate in:

```cpp
map<uint16_t, vector<uint8_t>> ooo;
```

## Segment in ordine

```cpp
if (seq == expected_seq)
```

Segmentul este livrat si se verifica segmentele buffered.

## Segment out-of-order

```cpp
else if ((int16_t)(seq - expected_seq) > 0)
```

Segmentul este stocat temporar.

---

# 9. ACK cumulativ

Receiverul trimite:

```text
ACK = next expected seq
```

Exemplu:

| Primite | ACK |
|---|---|
| 0 | 1 |
| 0,1 | 2 |
| 0,1,2 | 3 |

Dacă lipseste segmentul 2:

| Primite | ACK |
|---|---|
| 0,1,3 | 2 |

---

# 10. Retransmisie

Protocolul foloseste:

- timeout retransmission;
- fast retransmit.

---

# 11. Timeout Retransmission

Fiecare segment memoreaza:

```cpp
timespec t_sent;
```

Dacă timeout-ul expira:

```cpp
for (auto &seg : sx->wire)
    wire_send(con, seg);
```

Se retransmite intreaga fereastra.

---

# 12. Fast Retransmit

La 3 duplicate ACK-uri:

```cpp
if (sx->dup_acks == 3)
```

Senderul retransmite imediat segmentul presupus pierdut.

---

# 13. RTT Estimation

Protocolul implementeaza estimatorul Jacobson/Karn.

Formula RTO:

```text
RTO = SRTT + 4 * RTTVAR
```

```cpp
sx->rto = sx->srtt + 4.0 * sx->rttvar;
```

---

# 14. Karn Algorithm

RTT nu este masurat pentru segmente retransmise:

```cpp
if (!w.resent)
    rtt_update(...)
```

---

# 15. Congestion Window (cwnd)

Fereastra este calculata din BDP:

```text
BDP = bandwidth × RTT
```

```cpp
double bdp_bytes = (g_speed * 125.0) * rtt_ms;
```

---

# 16. Segmentare

Datele sunt puse in `outbuf` si apoi segmentate:

```cpp
w.len = min(MAX_DATA_SIZE, sx->outbuf.size())
```

---

# 17. Bufferul aplicatiei

Receiverul livreaza datele prin:

```cpp
deque<uint8_t> appbuf;
```

Functia utilizata:

```cpp
recv_data()
```

# 18. Flux complet al protocolului

```text
Client                         Server

SYN ------------------------->

                    SYN-ACK(port nou)

<-----------------------------

ACK ------------------------->

DATA(seq=0) ----------------->

<----------------------------- ACK=1

DATA(seq=1) ----------------->

<----------------------------- ACK=2
```

