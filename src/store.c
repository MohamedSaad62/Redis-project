#include <stdio.h>
#include <stdlib.h>
#include <errno.h>
#include <limits.h>
#include <string.h>
#include <time.h>
#include "store.h"

#define MAX_KEYS 1024

struct kv_entry {
	char *key;
	int key_len;
	char *value;
	int value_len;
	long long expires_at;   // absolute time in ms (see now_ms), 0 = never expires
};

static struct kv_entry store[MAX_KEYS];
static int store_count = 0;

long long now_ms(void) {
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (long long) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Returns the index of the entry whose key equals (key, key_len), or -1. */
static int kv_find(const char *key, int key_len) {
	for (int i = 0; i < store_count; i++) {
		if (store[i].key_len == key_len && memcmp(store[i].key, key, key_len) == 0)
			return i;
	}
	return -1;
}

/* Frees entry idx and fills the hole with the last entry. */
static void kv_remove(int idx) {
	free(store[idx].key);
	free(store[idx].value);
	store[idx] = store[--store_count];
}

int kv_set(const char *key, int key_len, const char *value, int value_len, long long ttl_ms) {
	long long expires_at = ttl_ms > 0 ? now_ms() + ttl_ms : 0;

	char *new_value = malloc(value_len > 0 ? value_len : 1);
	if (new_value == NULL) return -1;
	memcpy(new_value, value, value_len);

	int idx = kv_find(key, key_len);
	if (idx >= 0) {
		// key exists: replace the old value (and its expiry)
		free(store[idx].value);
		store[idx].value = new_value;
		store[idx].value_len = value_len;
		store[idx].expires_at = expires_at;
		return 0;
	}

	if (store_count >= MAX_KEYS) {
		free(new_value);
		return -1;
	}

	char *new_key = malloc(key_len > 0 ? key_len : 1);
	if (new_key == NULL) {
		free(new_value);
		return -1;
	}
	memcpy(new_key, key, key_len);

	store[store_count].key = new_key;
	store[store_count].key_len = key_len;
	store[store_count].value = new_value;
	store[store_count].value_len = value_len;
	store[store_count].expires_at = expires_at;
	store_count++;
	return 0;
}

int kv_get(const char *key, int key_len, const char **value, int *value_len) {
	int idx = kv_find(key, key_len);
	if (idx < 0) return -1;

	// lazy expiry: delete the key the first time we notice it has expired
	if (store[idx].expires_at != 0 && now_ms() >= store[idx].expires_at) {
		kv_remove(idx);
		return -1;
	}

	*value = store[idx].value;
	*value_len = store[idx].value_len;
	return 0;
}

int kv_count(void) {
	return store_count;
}

int kv_key_at(int i, const char **key, int *key_len) {
	if (store[i].expires_at != 0 && now_ms() >= store[i].expires_at) return -1;
	*key = store[i].key;
	*key_len = store[i].key_len;
	return 0;
}

/*
 * Strictly parses a stored string as a 64-bit integer: optional '-', then digits, no spaces, no
 * leading zeros ("007" and "-0" are not integers). Returns 0 on success, -1 otherwise.
 */
static int parse_int(const char *s, int len, long long *out) {
	if (len < 1 || len > 20) return -1;

	int i = (s[0] == '-') ? 1 : 0;
	if (i == len) return -1;                                  // just "-"
	for (int j = i; j < len; j++) {
		if (s[j] < '0' || s[j] > '9') return -1;
	}
	if (s[i] == '0' && (len - i > 1 || i == 1)) return -1;    // leading zero, or "-0"

	char buf[24];
	memcpy(buf, s, len);                                      // the value isn't NUL-terminated
	buf[len] = '\0';
	errno = 0;
	long long v = strtoll(buf, NULL, 10);
	if (errno == ERANGE) return -1;                           // doesn't fit in 64 bits
	*out = v;
	return 0;
}

int kv_incr(const char *key, int key_len, long long *result) {
	const char *value;
	int value_len;

	if (kv_get(key, key_len, &value, &value_len) != 0) {
		// no such key (or it expired): it starts from 0, so the result is 1
		if (kv_set(key, key_len, "1", 1, 0) != 0) return -3;
		*result = 1;
		return 0;
	}

	long long v;
	if (parse_int(value, value_len, &v) != 0) return -1;
	if (v == LLONG_MAX) return -2;
	v++;

	// store the new value in place: unlike kv_set, this keeps the key's expiry
	char buf[32];
	int n = snprintf(buf, sizeof(buf), "%lld", v);
	char *new_value = malloc(n);
	if (new_value == NULL) return -3;
	memcpy(new_value, buf, n);

	int idx = kv_find(key, key_len);          // exists: kv_get just found it
	free(store[idx].value);
	store[idx].value = new_value;
	store[idx].value_len = n;

	*result = v;
	return 0;
}