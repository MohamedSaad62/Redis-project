#ifndef BLOCKED_H
#define BLOCKED_H

/*
 * Registers client fd as blocked on BLPOP for the list at key. deadline is an absolute time in
 * milliseconds (same scale as now_ms() in store.h), or 0 to wait forever.
 * Returns 0 on success, -1 on failure.
 */
int blocked_add(int fd, const char *key, int key_len, long long deadline);

/*
 * Registers client fd as blocked on XREAD: it waits for an entry with an id greater than ids[i]
 * to appear in any stream keys[i]. Everything is copied. deadline as for blocked_add.
 * Returns 0 on success, -1 on failure.
 */
int blocked_add_xread(int fd, int n_streams, char *const keys[], const int key_lens[],
                      char *const ids[], const int id_lens[], long long deadline);

/* Nearest deadline among all blocked clients, or 0 if none of them has a deadline. */
long long blocked_next_deadline(void);

/* Replies with a null array ("*-1\r\n") to every client whose deadline has passed, and unblocks it. */
void blocked_expire(long long now);

/*
 * Removes and returns the fd of the BLPOP client that has been waiting longest on the list at key,
 * or -1 if no client is waiting on it.
 */
int blocked_pop_waiter(const char *key, int key_len);

/*
 * Finds the first blocked XREAD client, at position from or later (0 to start), that waits on the
 * stream at key. Returns its position, or -1 if there is none. Positions are in arrival order
 * (smaller = waiting longer) and change when a client is removed.
 */
int blocked_find_xread(const char *key, int key_len, int from);

/*
 * Describes the blocked XREAD client at position index (from blocked_find_xread). The pointers
 * belong to the blocked list and are valid until that client is removed.
 */
void blocked_xread_info(int index, int *fd, int *n_streams, char ***keys, int **key_lens,
                        char ***ids, int **id_lens);

/* Unblocks the client at position index without sending it anything. */
void blocked_remove_index(int index);

/* Forgets every blocked entry of client fd (used when the client disconnects). */
void blocked_remove_fd(int fd);

#endif