#include "queue.h"

/*
 * Allocate and initialize a new node.
 * Returns NULL on malloc failure.
 */
static Node* createNode(int fd, struct timeval arrival)
{
    Node* node = (Node*) malloc(sizeof(*node));
    if (!node) {
        return NULL; // allocation failed
    }
    node->fd = fd;
    node->arrival = arrival;
    node->prev = NULL;
    node->next = NULL;
    return node;
}

/*
 * Create a new Queue with given maxCapacity.
 * Returns NULL if allocation fails.
 */
Queue* createQueue(int maxCapacity)
{
    Queue* queue = (Queue*) malloc(sizeof(*queue));
    if (!queue) {
        return NULL; // allocation failed
    }
    queue->head = NULL;
    queue->tail = NULL;
    queue->currSize = 0;
    queue->maxSize = maxCapacity;
    return queue;
}

/*
 * Free all nodes in the queue, then free the queue itself.
 */
void destroyQueue(Queue* q)
{
    if (!q) {
        return;
    }
    Node* curr = q->head;
    while (curr) {
        Node* temp = curr->next;
        free(curr);
        curr = temp;
    }
    free(q);
}

/*
 * Add a new request (fd, arrival) to the tail of the queue
 * if not full. Otherwise, do nothing.
 */
void enqueue(Queue* q, int fd, struct timeval arrival)
{
    if (!q) {
        return;
    }
    if (q->currSize >= q->maxSize) {
        // queue is full; do nothing (or handle error differently)
        return;
    }

    Node* newNode = createNode(fd, arrival);
    if (!newNode) {
        // could not allocate node, just return (or handle error)
        return;
    }

    // If queue is empty
    if (q->currSize == 0) {
        q->head = newNode;
        q->tail = newNode;
    }
    else {
        // Link at the tail
        newNode->prev = q->tail;
        q->tail->next = newNode;
        q->tail = newNode;
    }

    q->currSize++;
}

/*
 * Remove from the head of the queue and return the fd.
 * If outArrival is not NULL, store the removed node's arrival time there.
 * Returns -1 if the queue is empty or invalid.
 */
int dequeue(Queue* q, struct timeval* outArrival)
{
    if (!q || q->currSize == 0) {
        return -1;
    }

    Node* front = q->head;
    int fd = front->fd;

    if (outArrival) {
        *outArrival = front->arrival;
    }

    // If only 1 node, head == tail
    if (q->head == q->tail) {
        q->head = NULL;
        q->tail = NULL;
    } else {
        q->head = front->next;
        q->head->prev = NULL;
    }

    free(front);
    q->currSize--;
    return fd;
}

/*
 * Remove from the tail of the queue and return the fd.
 * If outArrival is not NULL, store the removed node's arrival time there.
 * Returns -1 if the queue is empty or invalid.
 */
int popTail(Queue* q, struct timeval* outArrival)
{
    if (!q || q->currSize == 0) {
        return -1;
    }

    Node* last = q->tail;
    int fd = last->fd;

    if (outArrival) {
        *outArrival = last->arrival;
    }

    // If only 1 node, head == tail
    if (q->head == q->tail) {
        q->head = NULL;
        q->tail = NULL;
    } else {
        q->tail = last->prev;
        q->tail->next = NULL;
    }

    free(last);
    q->currSize--;
    return fd;
}

/*
 * Returns 1 if queue is full, 0 otherwise.
 * (Your server logic may handle block or drop.)
 */
int isFull(Queue* q)
{
    if (!q) {
        return 0;
    }
    return (q->currSize >= q->maxSize);
}

/*
 * Returns 1 if queue is empty, 0 otherwise.
 */
int isEmpty(Queue* q)
{
    if (!q) {
        return 1;
    }
    return (q->currSize == 0);
}

/*
 * Returns current size of the queue.
 */
int getSize(Queue* q)
{
    if (!q) {
        return -1;
    }
    return q->currSize;
}

/*
 * Optionally expand capacity by 1.
 * Not typically required, but included for completeness.
 */
void expandQueue(Queue* q)
{
    if (!q) {
        return;
    }
    q->maxSize++;
}

/*
 * Remove the node at position idx (0-based).
 * Returns the fd, or -1 if idx is invalid or queue is empty.
 */
int removeByIndex(Queue* q, int idx)
{
    if (!q || idx < 0 || idx >= q->currSize) {
        return -1;
    }

    // If removing the head
    if (idx == 0) {
        struct timeval dummy;
        return dequeue(q, &dummy);
    }
    // If removing the tail
    if (idx == q->currSize - 1) {
        struct timeval dummy;
        return popTail(q, &dummy);
    }

    // Otherwise, it's somewhere in the middle
    Node* curr = q->head;
    for (int i = 0; i < idx; i++) {
        curr = curr->next;
    }
    // Now curr is the node to remove
    int fd = curr->fd;

    Node* before = curr->prev;
    Node* after = curr->next;
    before->next = after;
    after->prev = before;

    free(curr);
    q->currSize--;
    return fd;
}

/*
 * Remove the node that has fd == <fd>.
 * Returns that fd on success or -1 if not found/queue empty.
 */
int removeByFd(Queue* q, int fd)
{
    if (!q || q->currSize == 0) {
        return -1;
    }

    // Check head
    if (q->head->fd == fd) {
        struct timeval dummy;
        dequeue(q, &dummy);
        return fd;
    }
    // Check tail
    if (q->tail->fd == fd) {
        struct timeval dummy;
        popTail(q, &dummy);
        return fd;
    }

    // Otherwise, search in the middle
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

    return -1; // not found
}
