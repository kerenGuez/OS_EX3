#include "sync_queue.h"

void push(Queue* q, int new_val,struct timeval arrival) {
    Node* new_node = malloc(sizeof(Node));
    info i = {.connfd =new_val,.arrival = arrival};
    new_node->value = i ;
    new_node->next = NULL;
    new_node->prev = NULL;


    if (q->tail == NULL) {
        q->tail = new_node;
        q->head = new_node;
    }
    else {
        new_node->next = q->tail;
        q->tail->prev = new_node;
        q->tail = new_node;
    }

    q->size++;

}

info pop(Queue* q) {
    info result = q->head->value;
    
    if (q->size == 1) {
        free(q->head);
        q->head = NULL;
        q->tail = NULL;
    }
    else {
        Node* new_head = q->head->prev;
        q->head->prev->next = NULL;
        free(q->head);
        q->head = new_head;
    }

    q->size--;
    return result;
}

info pop_tail(Queue* q)
{
    info result = q->tail->value;

    if (q->size == 1) {
        free(q->head);
        q->head = NULL;
        q->tail = NULL;
    }
    else {
        Node* new_tail = q->tail->next;
        q->tail->next->prev = NULL;
        free(q->tail);
        q->tail = new_tail;
    }
    q->size--;
    return result;
}

info erase(Queue* q, int pos) {
    if (pos >= q->size) {
        perror("ERROR: illegal removal operation");
        exit(1);
    }

    if (pos == 0) {
        return pop_tail(q);
    }
    else if (pos == q->size - 1) {
        return pop(q);
    }
    else {
        Node* curr = q->tail;
        info result = curr->value;
        int i = pos;
        while (i > 0) {
            curr = curr->next;
            result = curr->value;
            i--;
        }

        curr->next->prev = curr->prev;
        curr->prev->next = curr->next;
        free(curr);

        q->size--;
        return result;
    }
}

void initialize(Waiting_queue * dq, int max_size,char *policy) {

    strcpy(dq->policy,policy);
    Queue* waiting = malloc(sizeof(Queue));
    waiting->size = 0;
    waiting->head = NULL;
    waiting->tail = NULL;


    dq->q_waiting = waiting;
    dq->max_size = max_size;

    pthread_mutex_init(&dq->lock, NULL);
    pthread_cond_init(&dq->has_room, NULL);
    pthread_cond_init(&dq->has_waiting, NULL);
    pthread_cond_init(&dq->empty, NULL);
}

void sync_push(Waiting_queue * dq, int new_val, struct timeval start_req_arrival) {
    pthread_mutex_lock(&dq->lock);

    while (dq->activeSize + dq->q_waiting->size == dq->max_size) {

        if (strcmp("block",dq->policy)==0) {
            pthread_cond_wait(&dq->has_room, &dq->lock);
        }
        else if (strcmp("dt",dq->policy)==0) {
            Close(new_val);
            pthread_mutex_unlock(&dq->lock);
            return;
        }
        else if (strcmp("dh",dq->policy)==0) {
            if (dq->q_waiting->size == 0)
            {
                Close(new_val);
                pthread_mutex_unlock(&dq->lock);
                return;
            }
            Close(pop(dq->q_waiting).connfd);
            break;
        }
        else if (strcmp("bf",dq->policy)==0) {
            if (dq->activeSize + dq->q_waiting->size!=0)
            {
                pthread_cond_wait(&dq->empty, &dq->lock);
            }
            Close(new_val);
            pthread_mutex_unlock(&dq->lock);
            return;
        }
        else if (strcmp("random",dq->policy)==0) {

            snap(dq);
            break;
        }
    }
    push(dq->q_waiting, new_val,start_req_arrival);
    pthread_cond_signal(&dq->has_waiting);
    pthread_mutex_unlock(&dq->lock);
}

info sync_pop(Waiting_queue* dq) {
    pthread_mutex_lock(&dq->lock);

    while (dq->q_waiting->size == 0) {
        pthread_cond_wait(&dq->has_waiting, &dq->lock);
    }
    info result = pop(dq->q_waiting);

    return result;
    // the caller need to unlock
}

info sync_pop_tail(Waiting_queue* q)
{
    pthread_mutex_lock(&q->lock);
    if (q->q_waiting->size == 0)
    {
        info result = {.connfd = -1};
        return result;
    }
    info result = pop_tail(q->q_waiting);

    return result;
    // the caller need to unlock
}

void print_queue(Queue* q) {
    Node* curr = q->tail;
    while (curr != NULL) {
        printf("%d->", curr->value.connfd);
        curr = curr->next;
    }
    printf("\n");
}

//NOT ATOMIC - requires external lock
void snap(Waiting_queue* q) {
    srand(time(NULL));
    int snap_count = (int)ceil(q->q_waiting->size / 2.0);
    for (int i = 0; i < snap_count; i++) {
        int delete_pos = rand() / (RAND_MAX/q->q_waiting->size);
        print_queue(q->q_waiting);
        Close(erase(q->q_waiting, delete_pos).connfd);
        print_queue(q->q_waiting);
    }
}