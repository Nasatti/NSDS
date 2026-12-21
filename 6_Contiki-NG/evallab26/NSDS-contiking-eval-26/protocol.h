#ifndef PROTOCOL_H_
#define PROTOCOL_H_

#include <stdint.h>

#define UDP_CLIENT_PORT 8765
#define UDP_SERVER_PORT 5678

/* Request types (client -> server) */
#define REQ_PUSH 1
#define REQ_PULL 2

/* Response types (server -> client) */
#define RES_PUSH_DONE      1
#define RES_PUSH_SUSPENDED 2
#define RES_PULL_DONE      3
#define RES_PULL_SUSPENDED 4

typedef struct {
  uint8_t type;
  int32_t value;
} pc_request_t;

typedef struct {
  uint8_t type;
  int32_t value;
} pc_response_t;

#endif /* PROTOCOL_H_ */
