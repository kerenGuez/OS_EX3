/****************************************************************************/
/* server.c: Multi-threaded Web Server with VIP queue & Overload Policies   */
/****************************************************************************/
#include "segel.h"
#include "queue.h"
#include "request.h"

// ------------------------------------------------------------------
// Globals
// ------------------------------------------------------------------
static int g_numWorkers;     // number of normal worker threads
static int g_queueSize;      // maximum normal capacity (waiting+handling)
static char g_schedAlg[16];  // "block", "dt", "dh", "bf", "random"

// We keep 3 queues:
//   1) vip_queue: holds only VIP requests (REAL)
//   2) waiting_queue: normal requests waiting
//   3) handling_queue: normal or vip requests currently being served
Queue *vip_queue     = NULL;
Queue *waiting_queue = NULL;
Queue *handling_queue= NULL;

// Sync objects
pthread_mutex_t lock;
pthread_cond_t cond_worker;      // signals a worker that a normal job is ready
pthread_cond_t cond_vip;         // signals the VIP thread that a VIP job is ready
pthread_cond_t cond_newRequest;  // signals that space or request count changed

// VIP logic
int handling_vip = 0;  // 1 => VIP thread is active

// ------------------------------------------------------------------
// inSystem(): number of "normal" requests in waiting + handling
// ------------------------------------------------------------------
static int inSystem()
{
    return getSize(waiting_queue) + getSize(handling_queue) + getSize(vip_queue);
}

// ------------------------------------------------------------------
// isFullOfVIP(): if vip_queue >= g_queueSize => server "full of VIP" => block
// ------------------------------------------------------------------
static int isFullOfVIP()
{
    return (getSize(vip_queue) >= g_queueSize);
}

// ------------------------------------------------------------------
// blockWhileFullNormal(): while inSystem() >= g_queueSize => cond_wait
// ------------------------------------------------------------------
static void blockWhileFullNormal()
{
    while (inSystem() >= g_queueSize) {
        pthread_cond_wait(&cond_newRequest, &lock);
    }
}

// ------------------------------------------------------------------
// blockWhileFullVIP(): while vip_queue.size >= g_queueSize => cond_wait
// ------------------------------------------------------------------
static void blockWhileFullVIP()
{
    while (isFullOfVIP()) {
        pthread_cond_wait(&cond_newRequest, &lock);
    }
}

// ------------------------------------------------------------------
// dropHeadFromWaiting(): remove oldest from waiting_queue
//   If waiting queue is empty => do nothing
// ------------------------------------------------------------------
static void dropHeadFromWaiting()
{
    if (!isEmpty(waiting_queue)) {
        struct timeval dummy;
        int oldestFd = dequeue(waiting_queue, &dummy);
        if (oldestFd >= 0) {
            Close(oldestFd);
        }
    }
}

// ------------------------------------------------------------------
// dropTailFromWaiting(): remove the tail from waiting_queue
//   If empty => do nothing
// ------------------------------------------------------------------
static void dropTailFromWaiting()
{
    if (!isEmpty(waiting_queue)) {
        struct timeval dummy;
        int tailFd = popTail(waiting_queue, &dummy);
        if (tailFd >= 0) {
            Close(tailFd);
        }
    }
}

// ------------------------------------------------------------------
// dropRandomHalf(): remove half(ceil) from waiting_queue
// ------------------------------------------------------------------
static void dropRandomHalf()
{
    int n = getSize(waiting_queue);
    if (n <= 0) return;
    int toRemove = (n + 1)/2; 
    for (int i=0; i<toRemove && !isEmpty(waiting_queue); i++){
        int idx = rand() % getSize(waiting_queue);
        int fd = removeByIndex(waiting_queue, idx);
        if (fd >= 0){
            Close(fd);
        }
    }
}

// ------------------------------------------------------------------
// blockFlushLogic(): 
//   If new request is VIP => block if normal system is full, or if vip_queue is full
//   If new request is normal => wait system empty => drop new
// Return 1 => we forcibly closed new normal
// Return 0 => keep the VIP
// ------------------------------------------------------------------
static int blockFlushLogic(int connfd, int isVip)
{
    if (isVip) {
        // block normal if inSystem is full
        blockWhileFullNormal();
        // also if vip_queue is full => block
        blockWhileFullVIP();
        return 0; 
    } else {
        // normal => wait entire system empty
        while (!isEmpty(waiting_queue) || !isEmpty(handling_queue) || !isEmpty(vip_queue)) {
            pthread_cond_wait(&cond_newRequest, &lock);
        }
        // then drop new normal
        Close(connfd);
        return 1; 
    }
}

// ------------------------------------------------------------------
// handleOverloadIfFull: decides how to handle new request if system is "full."
//   Return 1 => forcibly closed new request
//   Return 0 => keep new request
// 
// The doc says "If waiting queue is empty => block no matter normal or vip."
// The doc also says "If we are full of VIP => block new VIP."
// 
// Specifically for "drop_tail" : 
//   - normal => drop the new normal immediately
//   - VIP => drop the tail of waiting_queue (i.e. last normal request) then add VIP. 
//     If waiting_queue is empty => block
// 
// Same logic for the other policies as described in your FAQ
// ------------------------------------------------------------------
static int handleOverloadIfFull(int connfd, int isVip)
{
    // 1) If isVip => check if vip_queue is full
    if (isVip && isFullOfVIP()) {
        // block if full of VIP
        blockWhileFullVIP();
    }

    // 2) Now check if the normal system is full => inSystem() >= g_queueSize
    if (inSystem() < g_queueSize) {
        // not full => we are good, no drop
        return 0;
    }

    // If the waiting queue is empty => block
    if (isEmpty(waiting_queue)) {
        blockWhileFullNormal();
        // re-check
        if (inSystem() < g_queueSize) {
            return 0;
        }
        // if STILL full => if new is VIP => block again, else drop new
		// TODO: IS this needed? should we really close the connection here in the 'else' clause?
        if (isVip) {
            blockWhileFullNormal();
            return 0;
        } else {
            Close(connfd);
            return 1;
        }
    }

    // waiting queue not empty => apply policy
    if (strcmp(g_schedAlg,"block")==0) {
        blockWhileFullNormal();
    }
    else if (strcmp(g_schedAlg,"dt")==0) {
        // "drop_tail"
        //   if new is normal => drop new
        //   if new is VIP => drop tail from waiting_queue => if empty => block => then add VIP
        if (isVip) {
            dropTailFromWaiting(); // if queue empty => does nothing
			// TODO: is this needed? why?
            if (isEmpty(waiting_queue) && inSystem() >= g_queueSize) {
                // if system still full => block
                blockWhileFullNormal();
            }
        } else {
            // normal => drop new
            Close(connfd);
            return 1;
        }
    }
	// TODO: If the waiting queue is empty you should block and so head is well defined and tail can be the last in queue or the request at hand if it is not vip. does this do it?
    else if (strcmp(g_schedAlg,"dh")==0) {
        // "drop_head"
        // remove oldest from waiting => then accept new
        dropHeadFromWaiting();
    }
    else if (strcmp(g_schedAlg,"random")==0) {
        // drop 50% from waiting => accept new
        dropRandomHalf();
    }
    else if (strcmp(g_schedAlg,"bf")==0) {
        // "block_flush"
        // if VIP => block 
        // if normal => wait system empty => drop new
        int res = blockFlushLogic(connfd, isVip);
        //TODO: why is this needed?
		if (res == 1) {
            // forcibly closed new normal
            return 1;
        }
    }
    else {
        // fallback => block
        blockWhileFullNormal();
    }

    // re-check
    if (inSystem() < g_queueSize) {
        return 0;
    }
    // STILL full => if VIP => block, else drop new
    if (isVip) {
        blockWhileFullNormal();
        return 0;
    } else {
        Close(connfd);
        return 1;
    }
}

// ------------------------------------------------------------------
// Worker Thread: picks normal requests if no VIP is active/pending
//                after finishing => signals cond_newRequest
// 
// .skip logic is after we pop from waiting_queue, if skip => popTail again
// ------------------------------------------------------------------
void *workerThread(void *arg)
{
    long my_id= *(long*)arg;
    free(arg);

    // thread stats
    threads_stats t_stats= malloc(sizeof(*t_stats));
    t_stats->id= (int)my_id;
    t_stats->stat_req=0;
    t_stats->dynm_req=0;
    t_stats->total_req=0;

    while(1){
        pthread_mutex_lock(&lock);
        while (isEmpty(waiting_queue) || handling_vip || !isEmpty(vip_queue)) {
            pthread_cond_wait(&cond_worker, &lock);
        }

        // pop from waiting
        struct timeval arrival;
        int connfd = dequeue(waiting_queue, &arrival);
        // put it in "handling"
        enqueue(handling_queue, connfd, arrival);

        pthread_mutex_unlock(&lock);

        // handle the request
        struct timeval startH, disp;
        gettimeofday(&startH,NULL);
        timersub(&startH,&arrival,&disp);

        t_stats->total_req++;
        int skipFlag = requestHandle(connfd, arrival, disp, t_stats);
        Close(connfd);

        pthread_mutex_lock(&lock);
        removeByFd(handling_queue, connfd);

        pthread_cond_signal(&cond_newRequest);
        pthread_cond_broadcast(&cond_worker);
        pthread_mutex_unlock(&lock);

        // skip logic
        if(skipFlag){
            pthread_mutex_lock(&lock);
            struct timeval skipT;
            int skipFd= popTail(waiting_queue, &skipT);
            if(skipFd!=-1){
                enqueue(handling_queue, skipFd, skipT);
            }
            pthread_mutex_unlock(&lock);

            if(skipFd!=-1){
                struct timeval st2, disp2;
                gettimeofday(&st2,NULL);
                timersub(&st2,&skipT,&disp2);
				// TODO: do you even need total_req--? what about when req A finishes (with suffix .skip) and B finishes (queue tail)?
                t_stats->total_req++;
                requestHandle(skipFd, skipT, disp2, t_stats);
                Close(skipFd);

                pthread_mutex_lock(&lock);
                removeByFd(handling_queue, skipFd);
                pthread_cond_signal(&cond_newRequest);
                pthread_cond_broadcast(&cond_worker);
                pthread_mutex_unlock(&lock);
            }
        }
    }
    return NULL;
}

// ------------------------------------------------------------------
// VIP Thread: picks from vip_queue, sets handling_vip=1 => blocks worker
// ------------------------------------------------------------------
void *vipThread(void *arg)
{
    long my_id= *(long*)arg;
    free(arg);

    threads_stats t_stats= malloc(sizeof(*t_stats));
    t_stats->id= (int)my_id;
    t_stats->stat_req=0;
    t_stats->dynm_req=0;
    t_stats->total_req=0;

    while(1){
        pthread_mutex_lock(&lock);
        while(isEmpty(vip_queue)){
            pthread_cond_wait(&cond_vip, &lock);
        }
        handling_vip=1;

        struct timeval arrival;
        int connfd= dequeue(vip_queue,&arrival);

        pthread_mutex_unlock(&lock);

        // handle
        struct timeval st, disp;
        gettimeofday(&st,NULL);
        timersub(&st,&arrival,&disp);

        t_stats->total_req++;
        requestHandle(connfd, arrival, disp, t_stats);
        Close(connfd);

        pthread_mutex_lock(&lock);
        handling_vip=0;
        if(isEmpty(vip_queue)){
            pthread_cond_broadcast(&cond_worker);
        }
        pthread_cond_signal(&cond_newRequest);
        pthread_mutex_unlock(&lock);
    }
    return NULL;
}

// ------------------------------------------------------------------
// getargs
// ------------------------------------------------------------------
void getargs(int *port, int *threads, int *queue_size, 
             char *schedalg, int argc, char *argv[])
{
    if(argc<5){
        fprintf(stderr,"Usage: %s <port> <threads> <queue_size> <policy>\n", argv[0]);
        exit(1);
    }
    *port= atoi(argv[1]);
    *threads= atoi(argv[2]);
    *queue_size= atoi(argv[3]);
    strcpy(schedalg, argv[4]);

    if(*port<=1024||*port>65535||*threads<=0||*queue_size<=0){
        fprintf(stderr,"invalid arguments\n");
        exit(1);
    }
}

// ------------------------------------------------------------------
// main
// ------------------------------------------------------------------
int main(int argc, char *argv[])
{
    srand((unsigned int)time(NULL));
    int port;
    getargs(&port, &g_numWorkers, &g_queueSize, g_schedAlg, argc, argv);

    // init sync
    pthread_mutex_init(&lock,NULL);
    pthread_cond_init(&cond_worker,NULL);
    pthread_cond_init(&cond_vip,NULL);
    pthread_cond_init(&cond_newRequest,NULL);

    // create queues
    vip_queue= createQueue(g_queueSize);
    waiting_queue= createQueue(g_queueSize);
    handling_queue= createQueue(g_numWorkers);

    // create normal worker threads
    pthread_t *workers= malloc(sizeof(pthread_t)* g_numWorkers);
    for(int i=0; i<g_numWorkers;i++){
        long *arg= malloc(sizeof(long));
        *arg= i;
        pthread_create(&workers[i],NULL, workerThread,arg);
    }

    // create VIP thread => ID = g_numWorkers
    pthread_t vip_thr;
    long *vipArg= malloc(sizeof(long));
    *vipArg= g_numWorkers;
    pthread_create(&vip_thr,NULL,vipThread,vipArg);

    // open listen
    int listenfd= Open_listenfd(port);
    if(listenfd<0) {
        exit(1);
    }

    while(1){
        struct sockaddr_in clientaddr;
        socklen_t clientlen= sizeof(clientaddr);
        int connfd= Accept(listenfd,(SA*)&clientaddr,&clientlen);
        if(connfd<0){
            continue;
        }

        // arrival
        struct timeval arrival;
        gettimeofday(&arrival,NULL);

        pthread_mutex_lock(&lock);

        // "REAL" => 1 => VIP, "GET" => 0 => normal
        int isVip= getRequestMetaData(connfd);

        // If server is "full of VIP" => block new VIP
		// TODO: How does it relate to "VIP Must wait if queue is empty"?
        if(isVip && isFullOfVIP()){
            blockWhileFullVIP();
        }

        // handle overload if normal system is full
        int dropped= handleOverloadIfFull(connfd,isVip);
		// TODO: why is this needed?
        if(dropped){
            pthread_mutex_unlock(&lock);
            continue;
        }

        // Not dropped => accept request
        if(isVip){
            enqueue(vip_queue, connfd, arrival);
			// TODO: why this?
            if(getSize(vip_queue)==1){
                pthread_cond_signal(&cond_vip);
            }
        } else {
            enqueue(waiting_queue, connfd, arrival);
            // if no vip => signal worker
			// TODO: why this check?
            if(!handling_vip && isEmpty(vip_queue)){
                pthread_cond_broadcast(&cond_worker);
            }
        }

        pthread_mutex_unlock(&lock);
    }
    return 0;
}
