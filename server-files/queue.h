#ifndef SERVER_FILES_QUEUE_H
#define SERVER_FILES_QUEUE_H

#include <stdio.h>
#include <stdlib.h>
#include <sys/time.h>

typedef struct Node {
    int fd;  // The connection file descriptor
    struct timeval  arrival;
    struct Node* prev;
    struct Node* next;
} Node;

typedef struct Queue {
    Node* head;
    Node* tail;
    int currSize;
    int maxSize;  // capacity for overload checks
} Queue;

Queue* createQueue(int maxCapacity);
void destroyQueue(Queue* q);
void enqueue(Queue* q, int fd, struct timeval arrival);
int dequeue(Queue* q, struct timeval* outArrival);
int popTail(Queue* q, struct timeval* outArrival);
int isFull(Queue* q);
int isEmpty(Queue* q);
int getSize(Queue* q);
void expandQueue(Queue* q);
int removeByIndex(Queue* q, int idx);
int removeByFd(Queue* q, int fd);

#endif //SERVER_FILES_QUEUE_H
