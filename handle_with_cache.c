#include "gfserver.h"
#include "cache-student.h"
#include <pthread.h>
#include <semaphore.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include "steque.h"

#define BUFSIZE (840)

pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t condvar = PTHREAD_COND_INITIALIZER;

typedef struct request {
    size_t size;
    char *name;
    char *file;
} request;

typedef struct segment {
    ssize_t length;
    sem_t write;
    sem_t read;
    char buffer[];
} segment;

extern steque_t* seg_init(int num, int size, steque_t *queue);
extern size_t get_segment_size();
extern int post_request(request req);
extern request* fetch_request();

ssize_t handle_with_cache(gfcontext_t *ctx, const char *path, void *arg) {
    steque_t *segqueue = arg;
    request req;

    pthread_mutex_lock(&mutex);
    while (steque_isempty(segqueue))
        pthread_cond_wait(&condvar, &mutex);
    req.name = steque_pop(segqueue);
    pthread_mutex_unlock(&mutex);

    req.file = (char*)path;
    req.size = get_segment_size();
    size_t SEGMENT_SIZE = req.size;

    int fd = shm_open(req.name, O_CREAT | O_RDWR, 0777);
    ftruncate(fd, SEGMENT_SIZE + sizeof(segment));

    segment* seg_ptr = mmap(NULL, SEGMENT_SIZE + sizeof(segment), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);

    post_request(req);

    sem_init(&seg_ptr->read, 1, 0);
    sem_wait(&seg_ptr->read);

    ssize_t total_len = seg_ptr->length;
    if (total_len <= 0) {
        gfs_sendheader(ctx, total_len == -1 ? GF_FILE_NOT_FOUND : GF_OK, 0);
        sem_destroy(&seg_ptr->read);
        sem_destroy(&seg_ptr->write);
        munmap(seg_ptr, SEGMENT_SIZE + sizeof(segment));
        pthread_mutex_lock(&mutex);
        steque_enqueue(segqueue, req.name);
        pthread_mutex_unlock(&mutex);
        pthread_cond_signal(&condvar);
        return 0;
    }

    gfs_sendheader(ctx, GF_OK, total_len);

    ssize_t sent_bytes = 0;
    size_t chunk_bytes = 0;

    while (sent_bytes < total_len) {
        sem_wait(&seg_ptr->read);
        size_t chunk = (total_len - sent_bytes < SEGMENT_SIZE) ? total_len - sent_bytes : SEGMENT_SIZE;
        chunk_bytes = gfs_send(ctx, seg_ptr->buffer, chunk);
        sent_bytes += chunk_bytes;
        sem_post(&seg_ptr->write);
    }

    pthread_mutex_lock(&mutex);
    steque_enqueue(segqueue, req.name);
    pthread_mutex_unlock(&mutex);
    pthread_cond_signal(&condvar);

    return total_len;
}
