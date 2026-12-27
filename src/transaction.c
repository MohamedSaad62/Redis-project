#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include "transaction.h"
#include "commands.h"
#include "resp.h"

struct txn {
	int active;            // 1 between MULTI and EXEC
	char **cmds;           // queued commands as raw RESP bytes (malloc'd copies)
	size_t *cmd_lens;
	int count;
	int cap;

	// keys the client asked to WATCH (malloc'd copies); they live until EXEC, DISCARD or disconnect
	char **watched;
	int *watched_lens;
	int watched_count;
	int watched_cap;
	int dirty;             // 1 if a watched key was modified since it was watched: EXEC must abort
};

// txns[fd] is the transaction state of the client on that fd
static struct txn txns[FD_SETSIZE];

// number of watched keys over all clients: while it is 0, writes don't need to look for watchers
static int total_watched = 0;

int txn_active(int fd) {
	return txns[fd].active;
}

int txn_begin(int fd) {
	if (txns[fd].active) return -1;
	txns[fd].active = 1;
	txns[fd].count = 0;
	return 0;
}

int txn_queue(int fd, const char *raw, size_t len) {
	struct txn *t = &txns[fd];

	if (t->count == t->cap) {
		int new_cap = t->cap == 0 ? 8 : t->cap * 2;
		char **new_cmds = realloc(t->cmds, new_cap * sizeof(char *));
		if (new_cmds == NULL) return -1;
		t->cmds = new_cmds;
		size_t *new_lens = realloc(t->cmd_lens, new_cap * sizeof(size_t));
		if (new_lens == NULL) return -1;
		t->cmd_lens = new_lens;
		t->cap = new_cap;
	}

	// copy the bytes: the receive buffer they came from is overwritten by the next recv
	char *copy = malloc(len > 0 ? len : 1);
	if (copy == NULL) return -1;
	memcpy(copy, raw, len);

	t->cmds[t->count] = copy;
	t->cmd_lens[t->count] = len;
	t->count++;
	return 0;
}

int txn_watch(int fd, const char *key, int key_len) {
	struct txn *t = &txns[fd];

	for (int i = 0; i < t->watched_count; i++) {
		if (t->watched_lens[i] == key_len && memcmp(t->watched[i], key, key_len) == 0)
			return 0;                                  // already watching this key
	}

	if (t->watched_count == t->watched_cap) {
		int new_cap = t->watched_cap == 0 ? 4 : t->watched_cap * 2;
		char **new_keys = realloc(t->watched, new_cap * sizeof(char *));
		if (new_keys == NULL) return -1;
		t->watched = new_keys;
		int *new_lens = realloc(t->watched_lens, new_cap * sizeof(int));
		if (new_lens == NULL) return -1;
		t->watched_lens = new_lens;
		t->watched_cap = new_cap;
	}

	char *copy = malloc(key_len > 0 ? key_len : 1);    // the argument points into the receive buffer
	if (copy == NULL) return -1;
	memcpy(copy, key, key_len);

	t->watched[t->watched_count] = copy;
	t->watched_lens[t->watched_count] = key_len;
	t->watched_count++;
	total_watched++;
	return 0;
}

void txn_key_modified(const char *key, int key_len) {
	if (total_watched == 0) return;                 // nobody watches anything: the common case

	for (int fd = 0; fd < FD_SETSIZE; fd++) {
		struct txn *t = &txns[fd];
		for (int i = 0; i < t->watched_count; i++) {
			if (t->watched_lens[i] == key_len && memcmp(t->watched[i], key, key_len) == 0) {
				t->dirty = 1;                       // this client's EXEC will now abort
				break;
			}
		}
	}
}

/* Frees the watched keys of t and clears its dirty flag. */
static void clear_watches(struct txn *t) {
	for (int i = 0; i < t->watched_count; i++) free(t->watched[i]);
	total_watched -= t->watched_count;
	free(t->watched);
	free(t->watched_lens);
	t->watched = NULL;
	t->watched_lens = NULL;
	t->watched_count = 0;
	t->watched_cap = 0;
	t->dirty = 0;           // nothing is watched any more, so there is nothing left to have changed
}

void txn_unwatch(int fd) {
	clear_watches(&txns[fd]);
}

void txn_reset(int fd) {
	struct txn *t = &txns[fd];
	for (int i = 0; i < t->count; i++) free(t->cmds[i]);
	free(t->cmds);
	free(t->cmd_lens);
	clear_watches(t);
	memset(t, 0, sizeof(*t));
}

void txn_exec(int fd, struct outbuf *ob) {
	struct txn *t = &txns[fd];

	// a watched key was modified since WATCH: abort. The queued commands are dropped without running
	// and the reply is a null array. (txn_reset also clears the watches and the dirty flag.)
	if (t->dirty) {
		buf_append_str(ob, "*-1\r\n");
		txn_reset(fd);
		return;
	}

	// the reply is an array with one element per queued command: "*<count>\r\n" + each command's own reply
	char header[32];
	int header_len = snprintf(header, sizeof(header), "*%d\r\n", t->count);
	buf_append(ob, header, header_len);

	for (int i = 0; i < t->count; i++) {
		char *argv[MAX_ARGS];
		int lens[MAX_ARGS];
		int argc = parse_resp(t->cmds[i], t->cmd_lens[i], argv, lens, MAX_ARGS);

		// transactions can't block: BLPOP / XREAD BLOCK answer as if their timeout had passed
		execute_command(fd, argv, lens, argc, ob, 0);
	}

	txn_reset(fd);       // the transaction is over
}