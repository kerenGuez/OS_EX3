#include "segel.h"
#include "queue.h"
#include "request.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <unistd.h>


void initializeServer(int threads_num, int queue_size, char *schedalg,
                      pthread_t *worker_threads, pthread_t *vip_thread);
void *workerThread(void *arg);
void *vipThread(void *arg);
void getargs(int *port, int *threads_num, int *queue_size,
             char *schedalg, int argc, char *argv[]);
int totalRequestsInSystem();

Queue *handling_queue, *waiting_queue, *vip_queue;

pthread_mutex_t lock;
pthread_cond_t cond_vip, cond_worker, cond_new_request;

int queue_size;
int handling_vip;  // 0 or 1 depending on whether the VIP thread is currently working.

void getargs(int *port, int *threads_num, int *q_size,
             char *schedalg, int argc, char *argv[])
{
    if (argc < 5) {
        fprintf(stderr, "Usage: %s <port> <threads_num> <queue_size> <schedalg>\n",
                argv[0]);
        exit(1);
    }
    *port = atoi(argv[1]);
    *threads_num = atoi(argv[2]);
    *q_size = atoi(argv[3]);
    strcpy(schedalg, argv[4]);

    // Basic validation
    if (*port <= 1024 || *port > 65535 || *threads_num <= 0 || *q_size <= 0) {
        fprintf(stderr, "Invalid arguments\n");
        exit(1);
    }
}

void initializeServer(int threads_num, int q_size, char *schedalg,
                      pthread_t *worker_threads, pthread_t *vip_thread)
{
    pthread_mutex_init(&lock, NULL);
    pthread_cond_init(&cond_vip, NULL);
    pthread_cond_init(&cond_worker, NULL);
    pthread_cond_init(&cond_new_request, NULL);

    vip_queue = createQueue(q_size);
    waiting_queue = createQueue(q_size);
    handling_queue = createQueue(threads_num);

    handling_vip = 0;
    queue_size = q_size;

    if (strcmp(schedalg, "block") != 0 &&
        strcmp(schedalg, "dt") != 0 &&
        strcmp(schedalg, "dh") != 0 &&
        strcmp(schedalg, "bf") != 0 &&
        strcmp(schedalg, "random") != 0)
    {
        fprintf(stderr, "Invalid scheduling algorithm: %s\n", schedalg);
        exit(1);
    }

    if (threads_num > q_size) {
        fprintf(stderr,
                "Warning: #threads > queue_size. Adjusting threads to %d\n",
                q_size);
        threads_num = q_size;
    }

    for (int i = 0; i < threads_num; i++) {
        long *arg = malloc(sizeof(long));
        *arg = i;  // unique ID for each worker
        if (pthread_create(&worker_threads[i], NULL, workerThread, arg) != 0) {
            perror("Failed to create worker thread");
            exit(1);
        }
    }

    // Create VIP thread, ID = threads_num
    long *vip_arg = malloc(sizeof(long));
    *vip_arg = threads_num;
    if (pthread_create(vip_thread, NULL, vipThread, vip_arg) != 0) {
        perror("Failed to create VIP thread");
        exit(1);
    }
}

void *workerThread(void *arg)
{
    long my_id = *(long*)arg;
    free(arg);
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    if (!t_stats) {
        fprintf(stderr, "Failed to allocate memory for worker thread_stats\n");
        pthread_exit(NULL);
    }
    t_stats->id = (int)my_id;
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->total_req= 0;

    while (1) {
        pthread_mutex_lock(&lock);
        // Wait while no GET requests, or if VIP has requests or is handling
        while (isEmpty(waiting_queue) || !isEmpty(vip_queue) || handling_vip) {
            pthread_cond_wait(&cond_worker, &lock);
        }
        struct timeval arrival_time = {0, 0};
        int connfd = dequeue(waiting_queue, &arrival_time);
        enqueue(handling_queue, connfd, arrival_time);
        pthread_mutex_unlock(&lock);
        printf("Worker Thread %ld processing request\n", my_id);
        fflush(stdout);
        struct timeval start_handle, dispatch_time;
        gettimeofday(&start_handle, NULL);
        timersub(&start_handle, &arrival_time, &dispatch_time);

        t_stats->total_req++;
        requestHandle(connfd, arrival_time, dispatch_time, t_stats);
        Close(connfd);
        pthread_mutex_lock(&lock);
        removeByFd(handling_queue, connfd);
        pthread_cond_signal(&cond_new_request);
        pthread_mutex_unlock(&lock);
    }
    free(t_stats);
    return NULL;
}

void *vipThread(void *arg)
{
    long my_id = *(long*)arg; // VIP thread ID = threads_num
    free(arg);
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    if (!t_stats) {
        fprintf(stderr, "Failed to allocate memory for VIP thread_stats\n");
        pthread_exit(NULL);
    }
    t_stats->id = (int)my_id;  // if N workers, VIP is ID=N
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->total_req= 0;

    while (1) {
        pthread_mutex_lock(&lock);
        // Wait until there's at least one VIP request
        while (isEmpty(vip_queue)) {
            pthread_cond_wait(&cond_vip, &lock);
        }

        handling_vip = 1;

        struct timeval arrival_time = {0, 0};
        int connfd = dequeue(vip_queue, &arrival_time);
        pthread_mutex_unlock(&lock);
        printf("VIP Thread (ID=%ld) processing request\n", my_id);
        fflush(stdout);

        struct timeval start_handle, dispatch_time;
        gettimeofday(&start_handle, NULL);
        timersub(&start_handle, &arrival_time, &dispatch_time);

        t_stats->total_req++;
        requestHandle(connfd, arrival_time, dispatch_time, t_stats);

        Close(connfd);

        pthread_mutex_lock(&lock);
        handling_vip = 0;

        // If no more VIP requests, let worker threads proceed
        if (isEmpty(vip_queue)) {
            pthread_cond_broadcast(&cond_worker);
        }

        // Freed capacity for new requests
        pthread_cond_signal(&cond_new_request);
        pthread_mutex_unlock(&lock);
    }
    free(t_stats);
    return NULL;
}

int totalRequestsInSystem()
{
    return getSize(vip_queue) + getSize(waiting_queue) + getSize(handling_queue);
}

int main(int argc, char *argv[])
{
    int listenfd, connfd, port, clientlen, threads_num;
    struct sockaddr_in clientaddr;
    char schedalg[16];

    getargs(&port, &threads_num, &queue_size, schedalg, argc, argv);

    pthread_t *worker_threads = malloc(sizeof(pthread_t) * threads_num);
    if (!worker_threads) {
        fprintf(stderr, "Failed to allocate memory for worker threads\n");
        exit(1);
    }
    pthread_t vip_thr;

    initializeServer(threads_num, queue_size, schedalg, worker_threads, &vip_thr);

    listenfd = Open_listenfd(port);
    if (listenfd < 0) {
        fprintf(stderr, "Failed to open listening socket on port %d\n", port);
        exit(1);
    }

    while (1) {
        clientlen = sizeof(clientaddr);
        connfd = Accept(listenfd, (SA *)&clientaddr, (socklen_t *)&clientlen);
        if (connfd < 0) {
            fprintf(stderr, "Failed to accept connection\n");
            continue;
        }

        struct timeval arrival_time;
        gettimeofday(&arrival_time, NULL);

        pthread_mutex_lock(&lock);

        while (totalRequestsInSystem() >= queue_size) {
            pthread_cond_wait(&cond_new_request, &lock);
        }

        // Determine if VIP or normal
        if (getRequestMetaData(connfd)) {
            enqueue(vip_queue, connfd, arrival_time);
            if (getSize(vip_queue) == 1) {
                pthread_cond_signal(&cond_vip);
            }
        } else {
            enqueue(waiting_queue, connfd, arrival_time);
            if (isEmpty(vip_queue) && !handling_vip) {
                pthread_cond_signal(&cond_worker);
            }
        }

        pthread_mutex_unlock(&lock);
    }
    free(worker_threads);
    return 0;
}
