#include <stdlib.h>
#include <string.h>
#include "list.h"

#define MAX_LISTS 1024

struct list_entry {
	char *key;
	int key_len;
	char **items;       // each element is a malloc'd copy
	int *item_lens;
	int count;          // number of elements in use
	int cap;            // allocated slots in items / item_lens
};

static struct list_entry lists[MAX_LISTS];
static int list_count = 0;

/* Returns the index of the list stored at (key, key_len), or -1. */
static int list_find(const char *key, int key_len) {
	for (int i = 0; i < list_count; i++) {
		if (lists[i].key_len == key_len && memcmp(lists[i].key, key, key_len) == 0)
			return i;
	}
	return -1;
}

/* Makes sure the list at idx has room for at least `needed` elements. */
static int list_reserve(struct list_entry *l, int needed) {
	if (needed <= l->cap) return 0;

	int new_cap = l->cap == 0 ? 8 : l->cap;
	while (new_cap < needed) new_cap *= 2;

	char **new_items = realloc(l->items, new_cap * sizeof(char *));
	if (new_items == NULL) return -1;
	l->items = new_items;

	int *new_lens = realloc(l->item_lens, new_cap * sizeof(int));
	if (new_lens == NULL) return -1;
	l->item_lens = new_lens;

	l->cap = new_cap;
	return 0;
}

/* Returns the index of the list at key, creating an empty one if needed. -1 on failure. */
static int list_find_or_create(const char *key, int key_len) {
	int idx = list_find(key, key_len);
	if (idx >= 0) return idx;

	// list doesn't exist yet: create it
	if (list_count >= MAX_LISTS) return -1;

	char *new_key = malloc(key_len > 0 ? key_len : 1);
	if (new_key == NULL) return -1;
	memcpy(new_key, key, key_len);

	idx = list_count++;
	lists[idx].key = new_key;
	lists[idx].key_len = key_len;
	lists[idx].items = NULL;
	lists[idx].item_lens = NULL;
	lists[idx].count = 0;
	lists[idx].cap = 0;
	return idx;
}

int list_rpush(const char *key, int key_len, char *elems[], int elem_lens[], int n_elems) {
	int idx = list_find_or_create(key, key_len);
	if (idx < 0) return -1;

	struct list_entry *l = &lists[idx];
	if (list_reserve(l, l->count + n_elems) != 0) return -1;

	for (int i = 0; i < n_elems; i++) {
		char *copy = malloc(elem_lens[i] > 0 ? elem_lens[i] : 1);
		if (copy == NULL) return -1;
		memcpy(copy, elems[i], elem_lens[i]);

		l->items[l->count] = copy;
		l->item_lens[l->count] = elem_lens[i];
		l->count++;
	}
	return l->count;
}

int list_range(const char *key, int key_len, long long start, long long stop,
               char ***items, int **lens) {
	int idx = list_find(key, key_len);
	if (idx < 0) return 0;                      // list doesn't exist -> empty
	struct list_entry *l = &lists[idx];

	long long n = l->count;
	if (start < 0) { start += n; if (start < 0) start = 0; }   // negative: count from the end
	if (stop < 0) stop += n;
	if (stop >= n) stop = n - 1;                // stop past the end -> last element

	if (start >= n || start > stop) return 0;   // nothing to return

	*items = l->items + start;
	*lens = l->item_lens + start;
	return (int) (stop - start + 1);
}

int list_lpush(const char *key, int key_len, char *elems[], int elem_lens[], int n_elems) {
	int idx = list_find_or_create(key, key_len);
	if (idx < 0) return -1;

	struct list_entry *l = &lists[idx];
	if (list_reserve(l, l->count + n_elems) != 0) return -1;

	// insert one element at a time at the front: "a" "b" "c" ends up as c, b, a
	for (int i = 0; i < n_elems; i++) {
		char *copy = malloc(elem_lens[i] > 0 ? elem_lens[i] : 1);
		if (copy == NULL) return -1;
		memcpy(copy, elems[i], elem_lens[i]);

		memmove(l->items + 1, l->items, l->count * sizeof(char *));      // shift right by one
		memmove(l->item_lens + 1, l->item_lens, l->count * sizeof(int));
		l->items[0] = copy;
		l->item_lens[0] = elem_lens[i];
		l->count++;
	}
	return l->count;
}

int list_len(const char *key, int key_len) {
	int idx = list_find(key, key_len);
	if (idx < 0) return 0;     // list doesn't exist -> length 0
	return lists[idx].count;
}

int list_lpop(const char *key, int key_len, char **elem, int *elem_len) {
	int idx = list_find(key, key_len);
	if (idx < 0 || lists[idx].count == 0) return -1;
	struct list_entry *l = &lists[idx];

	*elem = l->items[0];               // hand ownership of the element to the caller
	*elem_len = l->item_lens[0];

	memmove(l->items, l->items + 1, (l->count - 1) * sizeof(char *));      // shift left by one
	memmove(l->item_lens, l->item_lens + 1, (l->count - 1) * sizeof(int));
	l->count--;
	return 0;
}

int list_lpop_n(const char *key, int key_len, long long count, char ***elems, int **elem_lens) {
	int idx = list_find(key, key_len);
	if (idx < 0 || lists[idx].count == 0) return -1;
	struct list_entry *l = &lists[idx];

	int n = count < l->count ? (int) count : l->count;   // can't remove more than the list has

	char **out = malloc((n > 0 ? n : 1) * sizeof(char *));
	int *out_lens = malloc((n > 0 ? n : 1) * sizeof(int));
	if (out == NULL || out_lens == NULL) {
		free(out);
		free(out_lens);
		return -2;
	}

	// hand the first n elements to the caller...
	memcpy(out, l->items, n * sizeof(char *));
	memcpy(out_lens, l->item_lens, n * sizeof(int));

	// ...and shift the remaining ones to the front
	memmove(l->items, l->items + n, (l->count - n) * sizeof(char *));
	memmove(l->item_lens, l->item_lens + n, (l->count - n) * sizeof(int));
	l->count -= n;

	*elems = out;
	*elem_lens = out_lens;
	return n;
}