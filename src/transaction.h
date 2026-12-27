#ifndef TRANSACTION_H
#define TRANSACTION_H

#include <stddef.h>
#include "buffer.h"

/* Returns 1 if the client on fd is inside a MULTI transaction. */
int txn_active(int fd);

/* Starts a transaction for fd. Returns 0, or -1 if one is already open. */
int txn_begin(int fd);

/* Queues a copy of the raw RESP bytes of a command. Returns 0, or -1 if out of memory. */
int txn_queue(int fd, const char *raw, size_t len);

/*
 * Must be called whenever a command modifies a key. Every client that WATCHes that key is marked as
 * "dirty", so its EXEC will abort. It counts who modified the key and how: a key that was changed and
 * then set back to its old value is still dirty.
 */
void txn_key_modified(const char *key, int key_len);

/*
 * Runs every queued command in order and appends the reply for EXEC to ob: an array holding one
 * reply per command. If a watched key was modified since WATCH, nothing is run and the reply is a
 * null array instead. Either way the transaction ends and the watches are cleared.
 */
void txn_exec(int fd, struct outbuf *ob);

/*
 * Adds key to the client's list of watched keys (a key already in the list is not added twice).
 * Returns 0, or -1 if out of memory.
 */
int txn_watch(int fd, const char *key, int key_len);

/* Forgets all of the client's watched keys and clears its dirty flag. The transaction (if open) stays open. */
void txn_unwatch(int fd);

/* Ends the client's transaction and forgets its watched keys, freeing its queue (EXEC, DISCARD, disconnect). */
void txn_reset(int fd);

#endif