// In case you want to implement the shared memory IPC as a library
// You may use this file. It is optional.
//
#ifndef SHM_CHANNEL_H
#define SHM_CHANNEL_H

#define _GNU_SOURCE
#define MAX_CACHE_REQUEST_LEN 6112
#define MAX_SIMPLE_CACHE_QUEUE_SIZE 783
#define REQ_MQ "/request_mq"
#define SEPARATOR "|||||"

#include <errno.h>
#include <getopt.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <fcntl.h>
#include <pthread.h>
#include <semaphore.h>
#include <mqueue.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/mman.h>

#include "steque.h"

typedef struct segment {
    ssize_t length;
    sem_t write;
    sem_t read;
    char buffer[];
} segment;

typedef struct request {
    size_t size;
    char *name;
    char *file;
} request;

extern unsigned long cache_delay;
steque_t* seg_init(int count, int size, steque_t *queue);
size_t get_segment_size();

char* mq_receive_str();
int post_request(request req);
request* fetch_request();

#endif
