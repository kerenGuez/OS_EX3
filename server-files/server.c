#include "segel.h"
#include "queue.h"
#include "request.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <unistd.h>

//---------------------------------------------------------------------------------
// Declarations
//---------------------------------------------------------------------------------
void initializeServer(int threads_num, int queue_size, char *schedalg,
                      pthread_t *worker_threads, pthread_t *vip_thread);
void *workerThread(void *arg);
void *vipThread(void *arg);
void getargs(int *port, int *threads_num, int *queue_size,
             char *schedalg, int argc, char *argv[]);
int totalRequestsInSystem();

//---------------------------------------------------------------------------------
// Globals
//---------------------------------------------------------------------------------
// Our improved queue library uses "Queue*" instead of older types.
Queue *handling_queue, *waiting_queue, *vip_queue;

pthread_mutex_t lock;
pthread_cond_t cond_vip, cond_worker, cond_new_request;

int queue_size;
int handling_vip;  // 0 or 1 depending on whether the VIP thread is currently working.

//---------------------------------------------------------------------------------
// Function to parse command-line arguments
//---------------------------------------------------------------------------------
void getargs(int *port, int *threads_num, int *queue_size,
             char *schedalg, int argc, char *argv[])
{
    if (argc < 5) {
        fprintf(stderr, "Usage: %s <port> <threads_num> <queue_size> <schedalg>\n",
                argv[0]);
        exit(1);
    }
    *port = atoi(argv[1]);
    *threads_num = atoi(argv[2]);
    *queue_size = atoi(argv[3]);
    strcpy(schedalg, argv[4]);

    // ---- No change here except ensuring we keep the port bounds check.
    if (*port <= 1024 || *port > 65535 || *threads_num <= 0 || *queue_size <= 0) {
        fprintf(stderr, "Invalid arguments\n");
        exit(1);
    }
}

//---------------------------------------------------------------------------------
// Function to initialize the server
//---------------------------------------------------------------------------------
void initializeServer(int threads_num, int q_size, char *schedalg,
                      pthread_t *worker_threads, pthread_t *vip_thread)
{
    // ---- No functional changes, just clarifying we now store pointers to the new queues.
    pthread_mutex_init(&lock, NULL);
    pthread_cond_init(&cond_vip, NULL);
    pthread_cond_init(&cond_worker, NULL);
    pthread_cond_init(&cond_new_request, NULL);

    // ---- Changed from "queueCreate" to "createQueue"
    //      because in the improved queue code the function is named createQueue().
    //      (If you kept the same name in your .c/.h, no change is needed.
    //       If not, adapt accordingly.)
    vip_queue = createQueue(q_size);
    waiting_queue = createQueue(q_size);
    handling_queue = createQueue(threads_num);

    handling_vip = 0; // Initially, the VIP thread is not busy.

    // Validate scheduling algorithm as before
    if (strcmp(schedalg, "block") != 0 &&
        strcmp(schedalg, "dt") != 0 &&
        strcmp(schedalg, "dh") != 0 &&
        strcmp(schedalg, "bf") != 0 &&
        strcmp(schedalg, "random") != 0)
    {
        fprintf(stderr, "Invalid scheduling algorithm: %s\n", schedalg);
        exit(1);
    }

    // Optional safety check to ensure we don’t have more threads than queue capacity
    if (threads_num > q_size) {
        fprintf(stderr,
                "Warning: Number of threads exceeds queue size. "
                "Adjusting threads_num to %d\n",
                q_size);
        threads_num = q_size;
    }

    // ---- No changes to creation of threads:
    for (int i = 0; i < threads_num; i++) {
        if (pthread_create(&worker_threads[i], NULL, workerThread, NULL) != 0) {
            perror("Failed to create worker thread");
            exit(1);
        }
    }

    if (pthread_create(vip_thread, NULL, vipThread, NULL) != 0) {
        perror("Failed to create VIP thread");
        exit(1);
    }
}

//---------------------------------------------------------------------------------
// Worker thread function
//---------------------------------------------------------------------------------
void *workerThread(void *arg)
{
    // ---- same as before: allocate and init stats structure
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    if (t_stats == NULL) {
        fprintf(stderr, "Failed to allocate memory for thread_stats\n");
        pthread_exit(NULL);
    }
    t_stats->id = 0; // or an ID based on the loop index, but here is 0
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->total_req = 0;

    while (1) {
        pthread_mutex_lock(&lock);

        // ---- In the new queue code, "queueEmpty(...)" was renamed to "isEmpty(...)".
        //      Also "vip_queue" is also a 'Queue*', so pass it to isEmpty().
        while (isEmpty(waiting_queue) || !isEmpty(vip_queue) || handling_vip) {
            pthread_cond_wait(&cond_worker, &lock);
        }

        // ---- We want to retrieve the FD from the waiting queue. Our new "dequeue()"
        //      signature is: int dequeue(Queue* q, struct timeval* outArrival).
        //      Currently, we only store {0,0} for arrival time. If you want
        //      the actual arrival from the queue, pass &arrival_time.
        //      If you don't care, pass NULL.
        //      For now, let's keep it simple by passing NULL
        //      because your code sets arrival_time = {0,0} anyway.
        struct timeval arrival_time = {0, 0};
        int connfd = dequeue(waiting_queue, NULL);

        // ---- We then enqueue the request into the "handling_queue"
        //      with the same arrival_time = {0,0} (or we can store the actual time).
        enqueue(handling_queue, connfd, arrival_time);

        printf("Worker Thread 0 processing request\n");
        fflush(stdout);

        // Dispatch time also 0
        struct timeval dispatch_time = {0, 0};

        // ---- The code calls requestHandle(...) while holding the lock.
        //      This might cause the log output to appear atomic,
        //      but it also serializes requests.
        //      Some solutions release the lock before requestHandle
        //      so threads run concurrently.
        //      I'll keep your logic as-is, just note that it forces only
        //      one request to be handled at a time.
        requestHandle(connfd, arrival_time, dispatch_time, t_stats);
        t_stats->total_req++;

        Close(connfd);

        // ---- We used to call "dequeueByReq(handling_queue, connfd);"
        //      but the improved queue code calls this "removeByFd(Queue *q, int fd)".
        removeByFd(handling_queue, connfd);

        // ---- Now signal the main thread that a new slot is free
        pthread_cond_signal(&cond_new_request);

        pthread_mutex_unlock(&lock);
    }

    // never reaches here in typical usage, but to be safe:
    free(t_stats);
    return NULL;
}

//---------------------------------------------------------------------------------
// VIP thread function
//---------------------------------------------------------------------------------
void *vipThread(void *arg)
{
    // same stats structure
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    if (t_stats == NULL) {
        fprintf(stderr, "Failed to allocate memory for VIP thread_stats\n");
        pthread_exit(NULL);
    }
    t_stats->id = 0;
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->total_req = 0;

    while (1) {
        pthread_mutex_lock(&lock);

        // ---- wait until a VIP request is actually in the queue
        while (isEmpty(vip_queue)) {
            pthread_cond_wait(&cond_vip, &lock);
        }

        handling_vip = 1;

        // ---- Dequeue from vip_queue
        //      again we can pass NULL for outArrival if we only want {0,0}.
        struct timeval arrival_time = {0, 0};
        int connfd = dequeue(vip_queue, NULL);

        // ---- Unlock before handling, as per your existing comment
        pthread_mutex_unlock(&lock);

        printf("VIP Thread processing request\n");
        fflush(stdout);

        struct timeval dispatch_time = {0, 0};
        requestHandle(connfd, arrival_time, dispatch_time, t_stats);
        t_stats->total_req++;

        Close(connfd);

        // Re-lock to update state
        pthread_mutex_lock(&lock);
        handling_vip = 0;

        // Since we just finished a VIP request,
        // let worker threads run if there are any waiting requests
        pthread_cond_broadcast(&cond_worker);
        pthread_cond_signal(&cond_new_request);

        pthread_mutex_unlock(&lock);
    }

    free(t_stats);
    return NULL;
}

//---------------------------------------------------------------------------------
// Function to calculate total requests in the system
//---------------------------------------------------------------------------------
// We replace old "queueSize(...)" calls with the new "getSize(...)".
int totalRequestsInSystem()
{
    // Summation of all requests in any of the three queues
    return getSize(vip_queue) + getSize(waiting_queue) + getSize(handling_queue);
}

//---------------------------------------------------------------------------------
// Main function
//---------------------------------------------------------------------------------
int main(int argc, char *argv[])
{
    int listenfd, connfd, port, clientlen, threads_num;
    struct sockaddr_in clientaddr;
    char schedalg[16];

    getargs(&port, &threads_num, &queue_size, schedalg, argc, argv);

    pthread_t *worker_threads = malloc(sizeof(pthread_t) * threads_num);
    if (worker_threads == NULL) {
        fprintf(stderr, "Failed to allocate memory for worker threads\n");
        exit(1);
    }
    pthread_t vip_thread;

    // Create the server with 'threads_num' worker threads
    initializeServer(threads_num, queue_size, schedalg, worker_threads, &vip_thread);

    // Listen on the specified port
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

        // You might want the real arrival time from gettimeofday(...)
        // but here we keep your logic of {0,0}.
        struct timeval arrival_time = {0, 0};

        pthread_mutex_lock(&lock);

        // If all queues are at capacity, block.
        while (totalRequestsInSystem() >= queue_size) {
            pthread_cond_wait(&cond_new_request, &lock);
        }

        // is it a VIP request?
        if (getRequestMetaData(connfd)) {
            // Insert into vip_queue
            enqueue(vip_queue, connfd, arrival_time);

            // If newly inserted request is the *only* VIP request, wake VIP thread
            if (getSize(vip_queue) == 1) {
                pthread_cond_signal(&cond_vip);
            }
        }
        else {
            // Insert into waiting_queue
            enqueue(waiting_queue, connfd, arrival_time);

            // If there are no VIP requests and VIP not handling,
            // we can wake a worker to handle
            if (isEmpty(vip_queue) && !handling_vip) {
                pthread_cond_signal(&cond_worker);
            }
        }

        pthread_mutex_unlock(&lock);
    }

    // never reached normally, but to be thorough:
    free(worker_threads);
    return 0;
}
