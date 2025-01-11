#include "segel.h"
#include "queue.h"
#include "request.h"
#include <pthread.h>

// 
// server.c: A very, very simple web server
//
// To run:
//  ./server <portnum (above 2000)>
//
// Repeatedly handles HTTP requests sent to this port number.
// Most of the work is done within routines written in request.c
//

// HW3: Parse the new arguments too

// Declarations
void initializeServer(int threads_num, int queue_size, char *schedalg, pthread_t *worker_threads, pthread_t *vip_thread);
void *workerThread(void *arg);
void *vipThread(void *arg);
void getargs(int *port, int *threads_num, int *queue_size, char *schedalg, int argc, char *argv[]);
int totalRequestsInSystem();

// Globals
Queue *handling_queue, *waiting_queue, *vip_queue;
pthread_mutex_t lock;
pthread_cond_t cond_vip, cond_worker, cond_new_request;
int queue_size;
int handling_vip;

void getargs(int *port, int *threads_num, int *queue_size, char *schedalg, int argc, char *argv[])
{
    if (argc < 5)
    {
        fprintf(stderr, "Usage: %s <port> <threads_num> <queue_size> <schedalg>\n", argv[0]);
        exit(1);
    }
    *port = atoi(argv[1]);
    *threads_num = atoi(argv[2]);
    *queue_size = atoi(argv[3]);
    strcpy(schedalg, argv[4]);

    if (*port <= 1024 || *port > 65535 || *threads_num <= 0 || *queue_size <= 0)
    {
        fprintf(stderr, "Invalid arguments\n");
        exit(1);
    }
}

void initializeServer(int threads_num, int queue_size, char *schedalg, pthread_t *worker_threads, pthread_t *vip_thread)
{
    pthread_mutex_init(&lock, NULL);
    pthread_cond_init(&cond_vip, NULL);
    pthread_cond_init(&cond_worker, NULL);
    pthread_cond_init(&cond_new_request, NULL);

    vip_queue = createQueue(queue_size);
    waiting_queue = createQueue(queue_size);
    handling_queue = createQueue(threads_num);

    handling_vip = 0;

    if (strcmp(schedalg, "block") != 0 && strcmp(schedalg, "dt") != 0 &&
        strcmp(schedalg, "dh") != 0 && strcmp(schedalg, "bf") != 0 && strcmp(schedalg, "random") != 0)
    {
        fprintf(stderr, "Invalid scheduling algorithm: %s\n", schedalg);
        exit(1);
    }

    if (threads_num > queue_size)
    {
        fprintf(stderr, "Warning: Number of threads exceeds queue size. Adjusting threads_num to %d\n", queue_size);
        threads_num = queue_size;
    }

    for (int i = 0; i < threads_num; i++)
    {
        pthread_create(&worker_threads[i], NULL, workerThread, (void *)(size_t)i);
    }

    pthread_create(vip_thread, NULL, vipThread, NULL);
}

void *workerThread(void *arg)
{
    long thread_id = (long)arg;
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    t_stats->id = thread_id;
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->total_req = 0;

    while (1)
    {
        pthread_mutex_lock(&lock);

        while (isEmpty(waiting_queue) || !isEmpty(vip_queue) || handling_vip)
        {
            pthread_cond_wait(&cond_worker, &lock);
        }

        struct timeval arrival_time;
        int connfd = dequeue(waiting_queue, &arrival_time);
        enqueue(handling_queue, connfd, arrival_time);

        pthread_mutex_unlock(&lock);

        struct timeval dispatch_time;
        gettimeofday(&dispatch_time, NULL);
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
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    t_stats->id = -1; // VIP thread ID
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->total_req = 0;

    while (1)
    {
        pthread_mutex_lock(&lock);

        while (isEmpty(vip_queue))
        {
            pthread_cond_wait(&cond_vip, &lock);
        }

        handling_vip = 1;
        struct timeval arrival_time;
        int connfd = dequeue(vip_queue, &arrival_time);

        pthread_mutex_unlock(&lock);

        struct timeval dispatch_time;
        gettimeofday(&dispatch_time, NULL);
        t_stats->total_req++;
        requestHandle(connfd, arrival_time, dispatch_time, t_stats);
        Close(connfd);

        pthread_mutex_lock(&lock);
        handling_vip = 0;
        pthread_cond_broadcast(&cond_worker);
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
    pthread_t vip_thread;
    initializeServer(threads_num, queue_size, schedalg, worker_threads, &vip_thread);

    // 
    // HW3: Create some threads...
    //

    listenfd = Open_listenfd(port);
    while (1) {
        clientlen = sizeof(clientaddr);
        connfd = Accept(listenfd, (SA *)&clientaddr, (socklen_t *) &clientlen);
        //
        // HW3: In general, don't handle the request in the main thread.
        // Save the relevant info in a buffer and have one of the worker threads
        // do the work.
        //
        struct timeval arrival_time;
        gettimeofday(&arrival_time, NULL);

        pthread_mutex_lock(&lock);

        while (totalRequestsInSystem() >= queue_size)
        {
            pthread_cond_wait(&cond_new_request, &lock);
        }

        if (getRequestMetaData(connfd))
        {
            enqueue(vip_queue, connfd, arrival_time);
            if (getSize(vip_queue) == 1)
            {
                pthread_cond_signal(&cond_vip);
            }
        }
        else
        {
            enqueue(waiting_queue, connfd, arrival_time);
            pthread_cond_signal(&cond_worker);
        }

        pthread_mutex_unlock(&lock);
    }

    free(worker_threads);
    return 0;
}



    


 
