#ifndef __REQUEST_H__
#include "sync_queue.h"
info requestHandle(int fd,threads_stats ts,struct timeval arrival, struct timeval dispatch, Waiting_queue* q);

#endif
