#include "queue.h"

static Node* createNode(int fd, struct timeval arrival)
{
    Node* node = (Node*) malloc(sizeof(Node));
    node->fd = fd;
    node->arrival = arrival;
    node->prev = NULL;
    node->next = NULL;
    return node;
}

Queue* createQueue(int maxCapacity)
{
    Queue* queue = (Queue*) malloc(sizeof(Queue));
    queue->head = NULL;
    queue->tail = NULL;
    queue->currSize = 0;
    queue->maxSize = maxCapacity;
    return queue;
}

void destroyQueue(Queue* q)
{
    if (!q) return;
    Node* curr = q->head;
    while (curr) {
        Node* temp = curr->next;
        free(curr);
        curr = temp;
    }
    free(q);
}

void enqueue(Queue* q, int fd, struct timeval arrival)
{
    if (!q) return;

    if (q->currSize >= q->maxSize) {
        return;
    }

    Node* newNode = createNode(fd, arrival);
    if (!newNode) {
        // Could not allocate node, just return
        return;
    }

    if (q->currSize == 0) {
        q->head = newNode;
        q->tail = newNode;
    } else {
        newNode->prev = q->tail;
        q->tail->next = newNode;
        q->tail = newNode;
    }

    q->currSize++;
}

int dequeue(Queue* q, struct timeval* outArrival)
{
    if (!q || q->currSize == 0) {
        return -1;
    }

    // Remove from head side
    Node* front = q->head;
    int fd = front->fd;
    if (outArrival) {
        *outArrival = front->arrival;
    }

    // If only 1 node
    if (q->head == q->tail) {
        q->head = NULL;
        q->tail = NULL;
    }
    else {
        q->head = front->next;
        q->head->prev = NULL;
    }

    free(front);
    q->currSize--;

    return fd;
}

int popTail(Queue* q, struct timeval* outArrival)
{
    if (!q || q->currSize == 0) {
        return -1; // or EMPTYQUEUE
    }

    // Remove from tail side
    Node* last = q->tail;
    int fd = last->fd;

    if (outArrival) {
        *outArrival = last->arrival;
    }

    // If only 1 node
    if (q->head == q->tail) {
        q->head = NULL;
        q->tail = NULL;
    }
    else {
        q->tail = last->prev;
        q->tail->next = NULL;
    }

    free(last);
    q->currSize--;
    return fd;
}

int isFull(Queue* q)
{
    if (!q) return 0;
    return (q->currSize >= q->maxSize);
}

int isEmpty(Queue* q)
{
    if (!q) return 1;
    return (q->currSize == 0);
}

int getSize(Queue* q)
{
    if (!q) return -1;
    return q->currSize;
}

void expandQueue(Queue* q)
{
    if (!q) return;
    q->maxSize += 1;
}

// Removes the node at index (0-based), returns the fd or -1 if invalid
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
    int fd = curr->fd;

    // Link out
    Node* before = curr->prev;
    Node* after = curr->next;
    before->next = after;
    after->prev = before;

    free(curr);
    q->currSize--;
    return fd;
}

// Removes the node that has fd == <fd>, returns that fd or -1 if not found
int removeByFd(Queue* q, int fd)
{
    if (!q || q->currSize == 0) {
        return -1;
    }
    // Check if head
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
