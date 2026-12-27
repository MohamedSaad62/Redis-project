#ifndef REPLICATION_H
#define REPLICATION_H

#include <stddef.h>
#include "buffer.h"

// replica side: the connection to the master, or -1
extern int master_link_fd;

int replication_start(int port);
int replication_read_from_master(void);

// master side
void replication_add_replica(int fd);
void replication_remove_replica(int fd);
int replication_is_replica(int fd);
void replication_read_acks(int fd, const char *data, size_t len);
void replication_wait(int fd, long long needed, long long timeout_ms, struct outbuf *ob, int can_block);
long long replication_next_deadline(void);
void replication_serve_waiters(long long now);
void replication_propagate(char *const argv[], const int lens[], int argc);

#endif