#ifndef NODE_H
#define NODE_H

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

int q1(int **sockets, tracker_t *tracker); // UDP socket for tracker

#endif /* ifndef NODE_H */
