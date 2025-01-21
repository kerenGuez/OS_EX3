#include "queue.h"

// static Node* createNode(int fd, struct timeval arrival)
// {
//     Node* node = (Node*) malloc(sizeof(*node));
//     if (!node) {
//         return NULL; // allocation failed
//     }
//     node->fd = fd;
//     node->arrival = arrival;
//     node->prev = NULL;
//     node->next = NULL;
//     return node;
// }

Queue *createQueue(int maxCapacity) {
    Queue *q = (Queue *)malloc(sizeof(Queue));
    q->head = q->tail = NULL;
    q->currSize = 0;
    q->maxSize = maxCapacity;
    pthread_mutex_init(&q->lock, NULL);
    pthread_cond_init(&q->not_empty, NULL);
    pthread_cond_init(&q->not_full, NULL);
    return q;
}

void destroyQueue(Queue *q) {
    while (q->head != NULL) {
        Node *temp = q->head;
        q->head = q->head->next;
        free(temp);
    }
    pthread_mutex_destroy(&q->lock);
    pthread_cond_destroy(&q->not_empty);
    pthread_cond_destroy(&q->not_full);
    free(q);
}

void enqueue(Queue *q, int fd, struct timeval arrival) {
    pthread_mutex_lock(&q->lock);
    while (q->currSize >= q->maxSize) {
        pthread_cond_wait(&q->not_full, &q->lock);
    }

    Node *newNode = (Node *)malloc(sizeof(Node));
    newNode->fd = fd;
    newNode->arrival = arrival;
    newNode->prev = NULL;
    newNode->next = NULL;

    if (q->tail == NULL) {
        q->head = q->tail = newNode;
    } else {
        q->tail->next = newNode;
        newNode->prev = q->tail;
        q->tail = newNode;
    }
    q->currSize++;
    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);
}

int dequeue(Queue *q, struct timeval *outArrival) {
    pthread_mutex_lock(&q->lock);
    while (q->currSize == 0) {
        pthread_cond_wait(&q->not_empty, &q->lock);
    }

    Node *temp = q->head;
    int fd = temp->fd;
    *outArrival = temp->arrival;

    q->head = q->head->next;
    if (q->head == NULL) {
        q->tail = NULL;
    } else {
        q->head->prev = NULL;
    }

    free(temp);
    q->currSize--;
    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);

    return fd;
}

int popTail(Queue *q, struct timeval *outArrival) {
    pthread_mutex_lock(&q->lock);
    if (q->currSize == 0) {
        pthread_mutex_unlock(&q->lock);
        return -1;
    }

    Node *temp = q->tail;
    int fd = temp->fd;
    *outArrival = temp->arrival;

    q->tail = q->tail->prev;
    if (q->tail == NULL) {
        q->head = NULL;
    } else {
        q->tail->next = NULL;
    }

    free(temp);
    q->currSize--;
    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);

    return fd;
}

int isFull(Queue *q) {
    pthread_mutex_lock(&q->lock);
    int result = (q->currSize >= q->maxSize);
    pthread_mutex_unlock(&q->lock);
    return result;
}

int isEmpty(Queue *q) {
    pthread_mutex_lock(&q->lock);
    int result = (q->currSize == 0);
    pthread_mutex_unlock(&q->lock);
    return result;
}

int getSize(Queue *q) {
    pthread_mutex_lock(&q->lock);
    int size = q->currSize;
    pthread_mutex_unlock(&q->lock);
    return size;
}

void expandQueue(Queue* q)
{
    if (!q) {
        return;
    }
    q->maxSize++;
}

int removeByIndex(Queue* q, int idx)
{
    if (!q || idx < 0 || idx >= q->currSize) {
        return -1;
    }

    if (idx == 0) {
        struct timeval dummy;
        return dequeue(q, &dummy);
    }
    if (idx == q->currSize - 1) {
        struct timeval dummy;
        return popTail(q, &dummy);
    }

    Node* curr = q->head;
    for (int i = 0; i < idx; i++) {
        curr = curr->next;
    }
    int fd = curr->fd;

    Node* before = curr->prev;
    Node* after = curr->next;
    before->next = after;
    after->prev = before;

    free(curr);
    q->currSize--;
    return fd;
}

int removeByFd(Queue* q, int fd)
{
    if (!q || q->currSize == 0) {
        return -1;
    }

    if (q->head->fd == fd) {
        struct timeval dummy;
        dequeue(q, &dummy);
        return fd;
    }
    if (q->tail->fd == fd) {
        struct timeval dummy;
        popTail(q, &dummy);
        return fd;
    }

    Node* curr = q->head->next;
    while (curr != NULL) {
        if (curr->fd == fd) {
            Node* before = curr->prev;
            Node* after = curr->next;
            before->next = after;
            if (after) {
                after->prev = before;
            }
            free(curr);
            q->currSize--;
            return fd;
        }
        curr = curr->next;
    }

    return -1;
}
