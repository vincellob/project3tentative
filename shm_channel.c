#include "shm_channel.h"
#include <stdlib.h>
#include <stdio.h>
#include <mqueue.h>
#include <string.h>

static int SEG_SIZE = -1;

steque_t* seg_init(int count, int size, steque_t *queue) {
    SEG_SIZE = size;
    for (int i = 0; i < count; i++) {
        char *name = malloc(8);
        sprintf(name, "/%d", i);
        steque_enqueue(queue, name);
    }
    return queue;
}

size_t get_segment_size() {
    return SEG_SIZE;
}

char* mq_receive_str() {
    char *msg = malloc(MAX_CACHE_REQUEST_LEN);
    mqd_t mq = mq_open(REQ_MQ, O_RDONLY);
    if (mq == -1) { fprintf(stderr, "MQ open failed\n"); return NULL; }
    if (mq_receive(mq, msg, MAX_CACHE_REQUEST_LEN, 0) == -1) {
        fprintf(stderr, "MQ receive failed\n"); return NULL;
    }
    return msg;
}

int post_request(request req) {
    char *str;
    asprintf(&str, "%ld%s%s%s%s", req.size, SEPARATOR, req.name, SEPARATOR, req.file);
    mqd_t mq = mq_open(REQ_MQ, O_WRONLY);
    if (mq == -1) { free(str); fprintf(stderr, "MQ open failed\n"); return -1; }
    if (mq_send(mq, str, strlen(str) + 1, 0) == -1) { free(str); fprintf(stderr, "MQ send failed\n"); return -1; }
    free(str);
    return 1;
}

request* fetch_request() {
    char *msg = mq_receive_str();
    if (!msg) exit(1);

    request *req = malloc(sizeof(request));
    char* sz = strtok(msg, SEPARATOR);
    char* nm = strtok(NULL, SEPARATOR);
    char* fp = strtok(NULL, SEPARATOR);

    if (!sz || !nm || !fp) { free(msg); free(req); fprintf(stderr, "Invalid MQ\n"); return NULL; }

    req->size = atoi(sz);
    asprintf(&req->name, "%s", nm);
    asprintf(&req->file, "%s", fp);

    free(msg);
    return req;
}
