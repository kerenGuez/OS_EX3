#include "segel.h"
#include "request.h"
#include "sync_queue.h"
#include "pthread.h"
#include <unistd.h>
#include <sys/syscall.h>
#include <sys/types.h>

// 
// server.c: A very, very simple web server
//
// To run:
//  ./server <portnum (above 2000)>
//
// Repeatedly handles HTTP requests sent to this port number.
// Most of the work is done within routines written in request.c
//

typedef struct threadArgs {
    int id;
    Waiting_queue* q;
} ThreadArgs;

// HW3: Parse the new arguments too
void getargs(int *port, int *threads, int *queue_size, char *sched, int argc, char *argv[])
{
    if (argc <= 4) {
        fprintf(stderr, "Usage: %s <port> <threads> <queue_size> <schedalg>\n", argv[0]);
        exit(1);
    }

    *port = atoi(argv[1]);
    *threads = atoi(argv[2]);
    *queue_size = atoi(argv[3]);
    strcpy(sched,argv[4]);
}

void* threadHandleRequest(void* arg) {
    ThreadArgs* args = (ThreadArgs*)arg;
    Waiting_queue *dq = args->q;
    struct Threads_stats ts = {.id = args->id,.stat_req =0,.dynm_req=0,.total_req=0};
    printf("%d\n",args->id);
    info nextReq = {.connfd = -1};
    while (1) {
        info val = nextReq;
        if (nextReq.connfd == -1)
        {
            val = sync_pop(dq);
            dq->activeSize++;
            pthread_mutex_unlock(&dq->lock);// to prevent context switch in the return
        }

        struct timeval dispatch,served;
        gettimeofday(&served, NULL);
        timersub(&served, &val.arrival, &dispatch);
        nextReq = requestHandle(val.connfd,&ts,val.arrival,dispatch,dq);
        pthread_mutex_lock(&dq->lock);
        Close(val.connfd);
        dq->activeSize--;
        if (dq->activeSize + dq->q_waiting->size==0) {
            pthread_cond_signal(&dq->empty);
        }
        pthread_cond_signal(&dq->has_room);
        pthread_mutex_unlock(&dq->lock);
    }
    return NULL;
}

int main(int argc, char *argv[]) {
    int listenfd, connfd, port, clientlen;
    struct sockaddr_in clientaddr;
    int threads, queue_size;
    char sched[10];

    getargs(&port, &threads, &queue_size, sched, argc, argv);
    Waiting_queue * dq = malloc(sizeof(Waiting_queue));
    initialize(dq, queue_size,sched);

    pthread_t thread_arr[threads];

    for (int i = 0; i < threads; i++) {
        ThreadArgs* args = malloc(sizeof(ThreadArgs));
        args->id = i;
        args->q = dq;
        pthread_create(&thread_arr[i], NULL, threadHandleRequest, (void*)args);
    }


    listenfd = Open_listenfd(port);
    while (1) {
        clientlen = sizeof(clientaddr);
        connfd = Accept(listenfd, (SA *)&clientaddr, (socklen_t *) &clientlen);
        struct timeval start_req_arrival;
        gettimeofday(&start_req_arrival, NULL);
        sync_push(dq, connfd, start_req_arrival);
    }
}