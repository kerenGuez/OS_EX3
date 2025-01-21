#include "segel.h"
#include "queue.h"
#include "request.h"

// Function declarations
void initializeServer(int threads_num, int queue_size, char *schedalg,
                      pthread_t *worker_threads, pthread_t *vip_thread);
void *workerThread(void *arg);
void *vipThread(void *arg);
void getargs(int *port, int *threads_num, int *queue_size,
             char *schedalg, int argc, char *argv[]);
int totalRequestsInSystem();

// Declare global variables
Queue *handling_queue, *waiting_queue, *vip_queue;
pthread_mutex_t lock;
pthread_cond_t cond_vip, cond_worker, cond_new_request;
int queue_size;
int handling_vip;  // 0 or 1 depending on whether the VIP thread is currently working.

// Function to parse command line arguments
void getargs(int *port, int *threads_num, int *q_size,
             char *schedalg, int argc, char *argv[])
{
    if (argc < 5) { // Ensure enough arguments are passed
        fprintf(stderr, "Usage: %s <port> <threads_num> <queue_size> <schedalg>\n", argv[0]);
        exit(1);
    }
    *port = atoi(argv[1]); // Convert port number from string to int
    *threads_num = atoi(argv[2]); // Convert number of threads from string to int
    *q_size = atoi(argv[3]); // Convert queue size from string to int
    strcpy(schedalg, argv[4]); // Copy scheduling algorithm string

    // Basic validation
    if (*port <= 1024 || *port > 65535 || *threads_num <= 0 || *q_size <= 0) {
        fprintf(stderr, "Invalid arguments\n");
        exit(1);
    }
}

// Function to initialize server resources and create threads
void initializeServer(int threads_num, int q_size, char *schedalg,
                      pthread_t *worker_threads, pthread_t *vip_thread)
{
    pthread_mutex_init(&lock, NULL); // Initialize mutex for synchronizing threads
    pthread_cond_init(&cond_vip, NULL); // Initialize condition variable for VIP thread
    pthread_cond_init(&cond_worker, NULL); // Initialize condition variable for worker threads
    pthread_cond_init(&cond_new_request, NULL); // Initialize condition variable for new requests

    // Create queues for VIP, waiting, and handling requests
    vip_queue = createQueue(q_size);
    waiting_queue = createQueue(q_size);
    handling_queue = createQueue(threads_num);

    handling_vip = 0; // Initially, no VIP thread is working
    queue_size = q_size;

    // Check if the scheduling algorithm is valid
    if (strcmp(schedalg, "block") != 0 &&
        strcmp(schedalg, "dt") != 0 &&
        strcmp(schedalg, "dh") != 0 &&
        strcmp(schedalg, "bf") != 0 &&
        strcmp(schedalg, "random") != 0)
    {
//        fprintf(stderr, "Invalid scheduling algorithm: %s\n", schedalg);
        exit(1);
    }

    // Ensure the number of threads does not exceed the queue size
    if (threads_num > q_size) {
        threads_num = q_size;
    }

    // Create worker threads
    for (int i = 0; i < threads_num; i++) {
        long *arg = malloc(sizeof(long));
        *arg = i;  // Assign a unique ID for each worker
        if (pthread_create(&worker_threads[i], NULL, workerThread, arg) != 0) {
            perror("Failed to create worker thread");
            exit(1);
        }
    }

    // Create VIP thread with a unique ID (threads_num)
    long *vip_arg = malloc(sizeof(long));
    *vip_arg = threads_num;
    if (pthread_create(vip_thread, NULL, vipThread, vip_arg) != 0) {
        perror("Failed to create VIP thread");
        exit(1);
    }
}

// Worker thread function
void *workerThread(void *arg)
{
    long my_id = *(long*)arg; 
    free(arg);
    // allocate stats
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    if (!t_stats) {
//        fprintf(stderr, "Failed to allocate memory for worker thread_stats\n");
        pthread_exit(NULL);
    }
    t_stats->id = (int)my_id;
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->total_req= 0;

    while (1) {
        // 1) Lock + wait for a normal request if no VIP is working
        pthread_mutex_lock(&lock);
        while (isEmpty(waiting_queue) || !isEmpty(vip_queue) || handling_vip) {
            pthread_cond_wait(&cond_worker, &lock);
        }

        // 2) Dequeue request A from waiting queue, enqueue to "handling"
        struct timeval arrival_time = {0, 0};
        int connfd = dequeue(waiting_queue, &arrival_time);
        enqueue(handling_queue, connfd, arrival_time);

        pthread_mutex_unlock(&lock);

        // 3) Now we handle the request outside the lock
//        printf("Worker Thread %ld processing request\n", my_id);
        fflush(stdout);

        struct timeval start_handle, dispatch_time;
        gettimeofday(&start_handle, NULL);
        timersub(&start_handle, &arrival_time, &dispatch_time);

        t_stats->total_req++;
        // ---- HERE: requestHandle now returns "1" if it was .skip
        int isSkip = requestHandle(connfd, arrival_time, dispatch_time, t_stats);

        // Close A's connection
        Close(connfd);

        // 4) Re-lock, remove the fd from handling queue
        pthread_mutex_lock(&lock);
        removeByFd(handling_queue, connfd);
        // Wake up main thread or other workers
        pthread_cond_signal(&cond_new_request);
        pthread_mutex_unlock(&lock);

        // ////// SKIP LOGIC //////
        // If A had suffix ".skip", we must do steps: popTail -> handle B
        if (isSkip) {
            // Step 2) Pop the last request in waiting queue
            pthread_mutex_lock(&lock);
            struct timeval skipArr = {0,0};
            int skipFd = popTail(waiting_queue, &skipArr); 
            if (skipFd != -1) {
                // keep B “in the system” so totalRequestsInSystem counts it
                enqueue(handling_queue, skipFd, skipArr);
            }
            pthread_mutex_unlock(&lock);

            // Step 3) We already “handled A” above
            // Step 4) Now we handle B, if skipFd != -1
            if (skipFd != -1) {
                printf("Worker Thread %ld processing *skipped* request\n", my_id);
                fflush(stdout);

                struct timeval start_handle2, dispatch_time2;
                gettimeofday(&start_handle2, NULL);
                timersub(&start_handle2, &skipArr, &dispatch_time2);

                t_stats->total_req++;
                requestHandle(skipFd, skipArr, dispatch_time2, t_stats);
                Close(skipFd);

                // remove skipFd from handling_queue
                pthread_mutex_lock(&lock);
                removeByFd(handling_queue, skipFd);
                // Step 5) “Block for VIP if needed” is effectively 
                //         built into our normal logic. However, we 
                //         do signal that capacity is freed:
                pthread_cond_signal(&cond_new_request);
                pthread_mutex_unlock(&lock);
            }
        }
        // ////// END SKIP LOGIC //////
    }

    free(t_stats);
    return NULL;
}

// VIP thread function
void *vipThread(void *arg)
{
    long my_id = *(long*)arg; // Get VIP thread ID
    free(arg); // Free the memory allocated for the thread ID
    threads_stats t_stats = malloc(sizeof(struct Threads_stats)); // Allocate memory for thread statistics
    if (!t_stats) {
//        fprintf(stderr, "Failed to allocate memory for VIP thread_stats\n");
        pthread_exit(NULL);
    }
    t_stats->id = (int)my_id;  // Set the VIP thread's unique ID
    t_stats->stat_req = 0; // Initialize static request count
    t_stats->dynm_req = 0; // Initialize dynamic request count
    t_stats->total_req= 0; // Initialize total request count

    while (1) { // Infinite loop to keep the VIP thread running
        pthread_mutex_lock(&lock); // Lock the mutex to access shared resources
        // Wait until there's at least one VIP request in the queue
        while (isEmpty(vip_queue)) {
            pthread_cond_wait(&cond_vip, &lock); // Wait for a signal to proceed
        }

        handling_vip = 1; // Mark that the VIP thread is handling a request

        struct timeval arrival_time = {0, 0};
        int connfd = dequeue(vip_queue, &arrival_time); // Get a VIP request from the queue
        pthread_mutex_unlock(&lock); // Unlock the mutex after modifying the queues
//        printf("VIP Thread (ID=%ld) processing request\n", my_id); // Log the VIP thread's processing
        fflush(stdout);

        // Handle the VIP request and measure processing time
        struct timeval start_handle, dispatch_time;
        gettimeofday(&start_handle, NULL); // Get the current time
        timersub(&start_handle, &arrival_time, &dispatch_time); // Calculate the dispatch time

        t_stats->total_req++; // Increment total request count
        requestHandle(connfd, arrival_time, dispatch_time, t_stats); // Handle the VIP request

        Close(connfd); // Close the connection after handling

        pthread_mutex_lock(&lock); // Lock the mutex again to update shared resources
        handling_vip = 0; // Mark that the VIP thread is done handling a request

        // If no more VIP requests, allow worker threads to proceed
        if (isEmpty(vip_queue)) {
            pthread_cond_broadcast(&cond_worker); // Signal worker threads to continue
        }

        // Freed capacity for new requests
        pthread_cond_signal(&cond_new_request); // Signal that capacity is available for new requests
        pthread_mutex_unlock(&lock);
    }
    free(t_stats); // Free memory allocated for thread stats
    return NULL;
}

// Function to get the total number of requests in the system
int totalRequestsInSystem()
{
    return getSize(vip_queue) + getSize(waiting_queue) + getSize(handling_queue); // Sum the sizes of the queues
}

// function that drops approximately half of the requests in 'waiting_queue' randomly.
void dropRandomHalf(Queue *waiting_queue)
{
    // Get the current number of waiting requests.
    int n = getSize(waiting_queue);
    if (n <= 0) {
        return; 
    }

    // Decide how many requests to remove:
    int toRemove = (n + 1) / 2;  // integer division
    int count = 0;

    // In a loop, remove exactly 'toRemove' requests, if possible.
    while (count < toRemove && !isEmpty(waiting_queue))
    {
        // random index in the current range of the queue
        int removeIndex = rand() % getSize(waiting_queue);

        // remove that item
        int fd = removeByIndex(waiting_queue, removeIndex);
        if (fd != -1) {
            Close(fd); // close the connection
        }
        count++;
    }
}

// Main function where the server is set up and listens for incoming connections
int main(int argc, char *argv[])
{
    int listenfd, connfd, port, clientlen, threads_num;
    struct sockaddr_in clientaddr;
    char schedalg[16];

    srand((unsigned int) time(NULL));

    // 1) Parse arguments
    getargs(&port, &threads_num, &queue_size, schedalg, argc, argv); // Parse command line arguments

    // 2) Create threads & initialize server
    pthread_t *worker_threads = malloc(sizeof(pthread_t) * threads_num); // Allocate memory for worker threads
    if (!worker_threads) {
        exit(1);
    }
    pthread_t vip_thr; // Declare the VIP thread
    initializeServer(threads_num, queue_size, schedalg, worker_threads, &vip_thr); // Initialize server and threads

    // 3) Open listening socket
    listenfd = Open_listenfd(port); // Open a listening socket on the specified port
    if (listenfd < 0) {
        exit(1);
    }

    // 4) Main loop to accept connections
    while (1) { // Infinite loop to accept incoming connections
        clientlen = sizeof(clientaddr);
        connfd = Accept(listenfd, (SA *)&clientaddr, (socklen_t *)&clientlen); // Accept a new connection
        if (connfd < 0) {
            continue;
        }
        // Mark arrival time
        struct timeval arrival_time;
        gettimeofday(&arrival_time, NULL); // Get the arrival time of the request

        pthread_mutex_lock(&lock); // Lock the mutex to modify shared resources

        // ------------------
        //  Overload handling
        // -------------------
        // Handle overload if there are not enough buffers, i.e queue is full
        if (totalRequestsInSystem() >= queue_size) {
            // if the server is full of VIP requests, blocking should be applied
            // Check if VIP queue alone is full
            if (getSize(vip_queue) == queue_size) {
                // BLOCK if only VIP requests are filling up the server
                while (totalRequestsInSystem() >= queue_size) {
                    pthread_cond_wait(&cond_new_request, &lock);
                }
            }
            else {
                //
                // Otherwise, apply the policy specified in schedalg
                //
                if (isEmpty(waiting_queue)) {
                    while (totalRequestsInSystem() >= queue_size) {
                        pthread_cond_wait(&cond_new_request, &lock);
                    }
                }
                else if (strcmp(schedalg, "block") == 0) {
                    // -------------------------
                    // 1) BLOCK 
                    // -------------------------
                    while (totalRequestsInSystem() >= queue_size) {
                        pthread_cond_wait(&cond_new_request, &lock);
                    }

                } 
                else if (strcmp(schedalg, "dt") == 0) {
                    // if(getSize(vip_queue) == queue_size || getSize(waiting_queue) == 0) {
                    //       while (totalRequestsInSystem() >= queue_size) {
                    //         pthread_cond_wait(&cond_new_request, &lock);
                    //     }
                    // }
    
                    int isVip = getRequestMetaData(connfd); // returns 1 if "REAL", else 0

                    if (!isVip) {
                        // (1) If new request is regular ⇒ drop *this* new request
                        Close(connfd);
                        pthread_mutex_unlock(&lock);
                        continue; 
                    } 
                    else {
                        // (2) If new request is VIP ⇒ drop a tail from the regular waiting queue
                        if (!isEmpty(waiting_queue)) {
                            struct timeval dummy_time;
                            int old_fd = popTail(waiting_queue, &dummy_time);
                            if (old_fd != -1) {
                                Close(old_fd);  
                            }
                        }
                        // Then enqueue the new VIP request
                        enqueue(vip_queue, connfd, arrival_time);
                        if (getSize(vip_queue) == 1) {
                            pthread_cond_signal(&cond_vip);  
                        }
                        pthread_mutex_unlock(&lock);
                        continue; 
                    }
                }
                else if (strcmp(schedalg, "dh") == 0) {
                    // -------------------------
                    // 3) drop_head
                    // -------------------------
                    // Drop the oldest (waiting) request.
                    // If waiting_queue is empty, we just accept the new one
                    // if(getSize(vip_queue) == queue_size || getSize(waiting_queue) == 0) {
                    //       while (totalRequestsInSystem() >= queue_size) {
                    //         pthread_cond_wait(&cond_new_request, &lock);
                    //     }
                    // }
                    if (!isEmpty(waiting_queue)) {
                        struct timeval dummy_time;
                        int old_fd = dequeue(waiting_queue, &dummy_time);
                        Close(old_fd);
                    }
                }
                else if (strcmp(schedalg, "random") == 0) {
                    // -------------------------
                    // 4) drop_random (Bonus)
                    // -------------------------
                    // Drop 50% of the waiting requests randomly.
                    // Example logic below:
                    dropRandomHalf(waiting_queue); 
                }
                else if (strcmp(schedalg, "bf") == 0) {
                    // -------------------------
                    // 5) block_flush (Bonus)
                    // -------------------------
                    // According to instructions: block until 
                    //  (the queue is empty) AND (no threads are handling a request)
                    // Then drop the new request anyway.
                    while (!isEmpty(waiting_queue) || !isEmpty(handling_queue) || !isEmpty(vip_queue)) {
                        pthread_cond_wait(&cond_new_request, &lock);
                    }
                    // Now everything is empty - drop new request
                    Close(connfd);
                    pthread_mutex_unlock(&lock);
                    continue;  
                }
                // else {
                //     // Unknown scheduling policy: just block or handle error
                //     while (totalRequestsInSystem() >= queue_size) {
                //         pthread_cond_wait(&cond_new_request, &lock);
                //     }
                // }
            }
        }

        // ---------------------------------------------------
        // After possibly applying a policy, check again if we have capacity
        // If still no capacity, we must drop this new request
        // (especially relevant for 'dh' or 'random' if queue is STILL full)
        // ---------------------------------------------------
        if (totalRequestsInSystem() >= queue_size) {
            // If still full, drop the new one
            int isVip = getRequestMetaData(connfd); 
            if (isVip) {
                // block
                while (totalRequestsInSystem() >= queue_size) {
                    pthread_cond_wait(&cond_new_request, &lock);
                }
            }
            else {
                Close(connfd);
                pthread_mutex_unlock(&lock);
                continue;
            }
        }

        // ---------------------------------------------------
        // Enqueue the request: VIP vs Normal
        // ---------------------------------------------------
        if (getRequestMetaData(connfd)) {
            // VIP request
            enqueue(vip_queue, connfd, arrival_time);
            if (getSize(vip_queue) == 1) {
                pthread_cond_signal(&cond_vip);
            }
        } else {
            // Normal request
            enqueue(waiting_queue, connfd, arrival_time);
            // If VIP is not busy, signal a worker
            if (isEmpty(vip_queue) && handling_vip == 0) {
                pthread_cond_broadcast(&cond_worker);
            }
        }

        pthread_mutex_unlock(&lock);
    }

    free(worker_threads);
    return 0;
}
