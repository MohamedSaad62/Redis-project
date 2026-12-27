#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include "blocked.h"

#define MAX_BLOCKED 100

enum { KIND_BLPOP, KIND_XREAD };

struct blocked_client {
	int fd;                 // the client that is waiting
	int kind;               // KIND_BLPOP or KIND_XREAD
	long long deadline;     // absolute time in ms, 0 = wait forever

	// BLPOP: the list it waits on (malloc'd copy)
	char *key;
	int key_len;

	// XREAD: the streams it waits on and, for each, the id it has already seen (all malloc'd copies)
	int n_streams;
	char **keys;
	int *key_lens;
	char **ids;
	int *id_lens;
};

// kept in arrival order: index 0 has been waiting the longest
static struct blocked_client blocked[MAX_BLOCKED];
static int blocked_count = 0;

/* Frees everything an entry owns (safe on a partly built entry: unset pointers are NULL). */
static void entry_free(struct blocked_client *c) {
	free(c->key);
	for (int i = 0; i < c->n_streams; i++) {
		if (c->keys != NULL) free(c->keys[i]);
		if (c->ids != NULL) free(c->ids[i]);
	}
	free(c->keys);
	free(c->key_lens);
	free(c->ids);
	free(c->id_lens);
}

/* Removes entry i, keeping the remaining entries in arrival order. */
static void blocked_remove_at(int i) {
	entry_free(&blocked[i]);    // free what it owns before the memmove overwrites the pointers
	memmove(&blocked[i], &blocked[i + 1], (blocked_count - i - 1) * sizeof(struct blocked_client));
	blocked_count--;
}

int blocked_add(int fd, const char *key, int key_len, long long deadline) {
	if (blocked_count >= MAX_BLOCKED) return -1;

	char *key_copy = malloc(key_len > 0 ? key_len : 1);
	if (key_copy == NULL) return -1;
	memcpy(key_copy, key, key_len);

	struct blocked_client *c = &blocked[blocked_count++];
	memset(c, 0, sizeof(*c));
	c->fd = fd;
	c->kind = KIND_BLPOP;
	c->deadline = deadline;
	c->key = key_copy;
	c->key_len = key_len;
	return 0;
}

int blocked_add_xread(int fd, int n_streams, char *const keys[], const int key_lens[],
                      char *const ids[], const int id_lens[], long long deadline) {
	if (blocked_count >= MAX_BLOCKED) return -1;

	struct blocked_client c;
	memset(&c, 0, sizeof(c));
	c.fd = fd;
	c.kind = KIND_XREAD;
	c.deadline = deadline;
	c.n_streams = n_streams;
	c.keys = calloc(n_streams, sizeof(char *));      // calloc: all NULL, so a failed build can be freed
	c.ids = calloc(n_streams, sizeof(char *));
	c.key_lens = malloc(n_streams * sizeof(int));
	c.id_lens = malloc(n_streams * sizeof(int));
	if (c.keys == NULL || c.ids == NULL || c.key_lens == NULL || c.id_lens == NULL) {
		entry_free(&c);
		return -1;
	}

	for (int i = 0; i < n_streams; i++) {
		c.keys[i] = malloc(key_lens[i] > 0 ? key_lens[i] : 1);
		c.ids[i] = malloc(id_lens[i] > 0 ? id_lens[i] : 1);
		if (c.keys[i] == NULL || c.ids[i] == NULL) {
			entry_free(&c);
			return -1;
		}
		memcpy(c.keys[i], keys[i], key_lens[i]);
		memcpy(c.ids[i], ids[i], id_lens[i]);
		c.key_lens[i] = key_lens[i];
		c.id_lens[i] = id_lens[i];
	}

	blocked[blocked_count++] = c;
	return 0;
}

long long blocked_next_deadline(void) {
	long long next = 0;
	for (int i = 0; i < blocked_count; i++) {
		long long d = blocked[i].deadline;
		if (d != 0 && (next == 0 || d < next)) next = d;   // ignore "wait forever" clients
	}
	return next;
}

void blocked_expire(long long now) {
	for (int i = 0; i < blocked_count; i++) {
		if (blocked[i].deadline != 0 && now >= blocked[i].deadline) {
			// BLPOP and XREAD both answer a timeout with a null array
			const char *null_array = "*-1\r\n";
			send(blocked[i].fd, null_array, strlen(null_array), MSG_NOSIGNAL);
			blocked_remove_at(i);
			i--;   // slot i now holds the next entry
		}
	}
}

int blocked_pop_waiter(const char *key, int key_len) {
	for (int i = 0; i < blocked_count; i++) {
		if (blocked[i].kind == KIND_BLPOP && blocked[i].key_len == key_len
		    && memcmp(blocked[i].key, key, key_len) == 0) {
			int fd = blocked[i].fd;
			blocked_remove_at(i);
			return fd;
		}
	}
	return -1;
}

int blocked_find_xread(const char *key, int key_len, int from) {
	for (int i = from; i < blocked_count; i++) {
		if (blocked[i].kind != KIND_XREAD) continue;
		for (int k = 0; k < blocked[i].n_streams; k++) {
			if (blocked[i].key_lens[k] == key_len && memcmp(blocked[i].keys[k], key, key_len) == 0)
				return i;
		}
	}
	return -1;
}

void blocked_xread_info(int index, int *fd, int *n_streams, char ***keys, int **key_lens,
                        char ***ids, int **id_lens) {
	struct blocked_client *c = &blocked[index];
	*fd = c->fd;
	*n_streams = c->n_streams;
	*keys = c->keys;
	*key_lens = c->key_lens;
	*ids = c->ids;
	*id_lens = c->id_lens;
}

void blocked_remove_index(int index) {
	blocked_remove_at(index);
}

void blocked_remove_fd(int fd) {
	for (int i = 0; i < blocked_count; i++) {
		if (blocked[i].fd == fd) {
			blocked_remove_at(i);
			i--;
		}
	}
}