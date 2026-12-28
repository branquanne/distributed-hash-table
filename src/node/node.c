#include <stdlib.h>

typedef enum {
  Q1,
  Q2,
  Q3,
  Q4,
  Q5,
  Q6,
  Q7,
  Q8,
  Q9,
  Q10,
  Q11,
  Q12,
  Q13,
  Q14,
  Q15,
  Q16,
  Q17,
  Q18
} state;

typedef struct {
  int p_sock;
  int s_sock;
  int t_sock;
  int connect_sock;
} node_t;
int q1(int **sockets) {
  return 1; // Should USE PDU to send uint8 with value 200
}

int q2() {
  // send STUN_RESPNSE
  return 1;
}

int q3() {
  // Init self address and send NET_GET_NODE
  return 1;
}

// If NET_GET_NODE_RESPONSE == empty
int q4() {
  // Init table to network size
  return 1;
}

int q6() {
  // Start sending NET_ALIVE to tracker
  // Handle PDUs from each neighbour in the order they were sent
  return 1;
}

// If NET_GET_NODE_RESPONSE != empty
int q7() {
  // Send NET_JOIN to node and NET_GET_NODE_RESPONSE
  // Accept predecessor
  return 1;
}

int q8() {
  // init table connect to successor
  return 1;
}
