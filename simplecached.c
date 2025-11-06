#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <fcntl.h>
#include <getopt.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <printf.h>
#include <string.h>
#include <signal.h>
#include <limits.h>
#include <sys/signal.h>
#include <unistd.h>
#include "cache-student.h"
#include "steque.h"
#include "shm_channel.h"
#include "simplecache.h"

// CACHE_FAILURE
#if !defined(CACHE_FAILURE)
    #define CACHE_FAILURE (-1)
#endif 

pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t queue_cond = PTHREAD_COND_INITIALIZER;

steque_t *req_queue;
pthread_t *worker_threads;
unsigned long int cache_delay;

void* cache_worker(void* arg) {
    while (1) {
        pthread_mutex_lock(&queue_mutex);
        while (steque_isempty(req_queue))
            pthread_cond_wait(&queue_cond, &queue_mutex);
        request *req = steque_pop(req_queue);
        pthread_mutex_unlock(&queue_mutex);

        int fd = shm_open(req->name, O_RDWR, 0777);
        ftruncate(fd, req->size + sizeof(segment));
        segment* seg_ptr = mmap(NULL, req->size + sizeof(segment), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        close(fd);

        sem_init(&seg_ptr->write, 1, 1);

        int cache_fd = simplecache_get(req->file);
        if (cache_fd == -1) {
            seg_ptr->length = -1;
            sem_post(&seg_ptr->read);
            free(req->file); free(req);
            continue;
        }

        struct stat st;
        fstat(cache_fd, &st);
        seg_ptr->length = st.st_size;
        sem_post(&seg_ptr->read);

        off_t offset = 0;
        while (offset < st.st_size) {
            sem_wait(&seg_ptr->write);
            size_t bytes = pread(cache_fd, seg_ptr->buffer, req->size, offset);
            if (bytes <= 0) break;
            offset += bytes;
            sem_post(&seg_ptr->read);
        }

        free(req->file);
        free(req);
        sem_destroy(&seg_ptr->write);
        sem_destroy(&seg_ptr->read);
    }
    return NULL;
}

static void _sig_handler(int signo){
	if (signo == SIGTERM || signo == SIGINT){
		// This is where your IPC clean up should occur
		exit(signo);
	}
}

#define USAGE                                                                 \
"usage:\n"                                                                    \
"  simplecached [options]\n"                                                  \
"options:\n"                                                                  \
"  -c [cachedir]       Path to static files (Default: ./)\n"                  \
"  -t [thread_count]   Thread count for work queue (Default is 8, Range is 1-100)\n"      \
"  -d [delay]          Delay in simplecache_get (Default is 0, Range is 0-2500000 (microseconds)\n "	\
"  -h                  Show this help message\n"

//OPTIONS
static struct option gLongOptions[] = {
  {"cachedir",           required_argument,      NULL,           'c'},
  {"nthreads",           required_argument,      NULL,           't'},
  {"help",               no_argument,            NULL,           'h'},
  {"hidden",			 no_argument,			 NULL,			 'i'}, /* server side */
  {"delay", 			 required_argument,		 NULL, 			 'd'}, // delay.
  {NULL,                 0,                      NULL,             0}
};

void Usage() {
  fprintf(stdout, "%s", USAGE);
}

int main(int argc, char **argv) {
    int nthreads = 6;
	char *cachedir = "locals.txt";
	char option_char;

	/* disable buffering to stdout */
	setbuf(stdout, NULL);

	while ((option_char = getopt_long(argc, argv, "d:ic:hlt:x", gLongOptions, NULL)) != -1) {
		switch (option_char) {
			default:
				Usage();
				exit(1);
			case 't': // thread-count
				nthreads = atoi(optarg);
				break;				
			case 'h': // help
				Usage();
				exit(0);
				break;    
            case 'c': //cache directory
				cachedir = optarg;
				break;
            case 'd':
				cache_delay = (unsigned long int) atoi(optarg);
				break;
			case 'i': // server side usage
			case 'o': // do not modify
			case 'a': // experimental
				break;
		}
	}

	if (cache_delay > 2500000) {
		fprintf(stderr, "Cache delay must be less than 2500000 (us)\n");
		exit(__LINE__);
	}

	if ((nthreads>100) || (nthreads < 1)) {
		fprintf(stderr, "Invalid number of threads must be in between 1-100\n");
		exit(__LINE__);
	}
	if (SIG_ERR == signal(SIGINT, _sig_handler)){
		fprintf(stderr,"Unable to catch SIGINT...exiting.\n");
		exit(CACHE_FAILURE);
	}
	if (SIG_ERR == signal(SIGTERM, _sig_handler)){
		fprintf(stderr,"Unable to catch SIGTERM...exiting.\n");
		exit(CACHE_FAILURE);
	}

    simplecache_init(cachedir);
    req_queue = malloc(sizeof(steque_t));
    steque_init(req_queue);
    worker_threads = malloc(nthreads * sizeof(pthread_t));

    for (int i = 0; i < nthreads; i++) {
        if (pthread_create(&worker_threads[i], NULL, cache_worker, NULL) != 0) {
            fprintf(stderr, "Worker thread creation failed\n"); exit(1);
        }
    }

    struct mq_attr attr = {0};
    attr.mq_maxmsg = 10;
    attr.mq_msgsize = MAX_CACHE_REQUEST_LEN;
    mq_unlink(REQ_MQ);
    mqd_t mq = mq_open(REQ_MQ, O_CREAT | O_RDWR, 0777, &attr);
    if (mq == -1) { fprintf(stderr, "MQ open failed\n"); exit(1); }

    while (1) {
        request* req_recv = fetch_request();
        pthread_mutex_lock(&queue_mutex);
        steque_enqueue(req_queue, req_recv);
        pthread_cond_signal(&queue_cond);
        pthread_mutex_unlock(&queue_mutex);
    }

    return 0;
}
