#ifndef SYNC_QUEUE_H
#define SYNC_QUEUE_H

#include <stdio.h>
#include <pthread.h>
#include <math.h>
#include "segel.h"


typedef struct uInfo {
    int connfd;
    struct timeval arrival;
} info;


typedef struct node {
    info value;
    struct node* prev;
    struct node* next;

} Node;

typedef struct queue {
    int size;
    Node* head;
    Node* tail;
} Queue;



void push(Queue* q, int new_val,struct timeval arrival);
info pop(Queue* q);
info erase(Queue* q, int pos);

typedef struct waiting_queue {
    Queue* q_waiting;
    int activeSize;
    int max_size;
    char  policy[10];
    pthread_mutex_t lock;
    pthread_cond_t has_room;
    pthread_cond_t has_waiting;
    pthread_cond_t empty;
} Waiting_queue;

void initialize(Waiting_queue* dq, int max_size,char *policy);
void sync_push(Waiting_queue* dq, int new_val,struct timeval start_req_arrival);
info sync_pop(Waiting_queue* dq);
info sync_pop_tail(Waiting_queue* q);
void snap(Waiting_queue* q);

#endif