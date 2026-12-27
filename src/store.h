#ifndef STORE_H
#define STORE_H

long long now_ms(void);
int kv_set(const char *key, int key_len, const char *value, int value_len, long long ttl_ms);
int kv_get(const char *key, int key_len, const char **value, int *value_len);
int kv_incr(const char *key, int key_len, long long *result);

/* For KEYS: how many slots there are, and the key in slot i (-1 if it has expired). */
int kv_count(void);
int kv_key_at(int i, const char **key, int *key_len);

#endif