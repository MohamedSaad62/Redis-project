#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <limits.h>
#include <time.h>
#include <errno.h>
#include "stream.h"

#define MAX_STREAMS 1024

struct stream {
	char *key;
	int key_len;
	struct stream_entry *entries;   // in the order they were added
	int count;
	int cap;
	unsigned long long last_ms;     // id of the most recent entry: new ids must be greater
	unsigned long long last_seq;
};

static struct stream streams[MAX_STREAMS];
static int stream_count = 0;

/* Returns the index of the stream at (key, key_len), or -1. */
static int stream_find(const char *key, int key_len) {
	for (int i = 0; i < stream_count; i++) {
		if (streams[i].key_len == key_len && memcmp(streams[i].key, key, key_len) == 0)
			return i;
	}
	return -1;
}

/* Returns the index of the stream at key, creating an empty one if needed. -1 on failure. */
static int stream_find_or_create(const char *key, int key_len) {
	int idx = stream_find(key, key_len);
	if (idx >= 0) return idx;

	if (stream_count >= MAX_STREAMS) return -1;

	char *new_key = malloc(key_len > 0 ? key_len : 1);
	if (new_key == NULL) return -1;
	memcpy(new_key, key, key_len);

	idx = stream_count++;
	streams[idx].key = new_key;
	streams[idx].key_len = key_len;
	streams[idx].entries = NULL;
	streams[idx].count = 0;
	streams[idx].cap = 0;
	streams[idx].last_ms = 0;
	streams[idx].last_seq = 0;
	return idx;
}

/* Parses one run of digits (no sign, no spaces). Returns 0 on success, -1 otherwise. */
static int parse_digits(const char *s, int len, unsigned long long *out) {
	if (len <= 0 || len >= 24) return -1;
	for (int i = 0; i < len; i++) {
		if (s[i] < '0' || s[i] > '9') return -1;
	}
	char num[24];
	memcpy(num, s, len);
	num[len] = '\0';

	errno = 0;
	*out = strtoull(num, NULL, 10);
	return errno == 0 ? 0 : -1;     // ERANGE: number too big
}

/*
 * Parses "<ms>-<seq>" (a bare "<ms>" means seq 0) or "<ms>-*" (sets *auto_seq to 1, seq is left 0).
 * Returns 0 on success, -1 if invalid.
 */
static int parse_id(const char *id, int id_len, unsigned long long *ms, unsigned long long *seq,
                    int *auto_seq) {
	*auto_seq = 0;

	int dash = -1;
	for (int i = 0; i < id_len; i++) {
		if (id[i] == '-') { dash = i; break; }
	}

	if (dash < 0) {
		*seq = 0;
		return parse_digits(id, id_len, ms);
	}
	if (parse_digits(id, dash, ms) != 0) return -1;

	if (id_len - dash - 1 == 1 && id[dash + 1] == '*') {   // "<ms>-*": generate the sequence number
		*auto_seq = 1;
		*seq = 0;
		return 0;
	}
	return parse_digits(id + dash + 1, id_len - dash - 1, seq);
}

/* Current Unix time in milliseconds (wall clock: stream ids use real time, unlike key expiry). */
static unsigned long long unix_ms(void) {
	struct timespec ts;
	clock_gettime(CLOCK_REALTIME, &ts);
	return (unsigned long long) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Frees everything an entry owns (safe on a partly built entry: unset pointers are NULL). */
static void entry_free(struct stream_entry *e) {
	if (e->fields != NULL) {
		for (int i = 0; i < e->n_fields; i++) free(e->fields[i]);
	}
	free(e->fields);
	free(e->field_lens);
	free(e->id);
}

int stream_xadd(const char *key, int key_len, const char *id, int id_len,
                char *fields[], int field_lens[], int n_fields,
                char *id_out, int id_out_size, int *id_out_len) {
	// 1. work out the final id and validate it before touching anything
	unsigned long long ms, seq;
	int auto_seq;
	int auto_ms = (id_len == 1 && id[0] == '*');   // "*": generate the whole id
	if (auto_ms) {
		ms = unix_ms();
		seq = 0;
		auto_seq = 1;                              // the sequence number is generated below too
	} else if (parse_id(id, id_len, &ms, &seq, &auto_seq) != 0) {
		return XADD_ERR_BAD_ID;
	}

	int idx = stream_find(key, key_len);
	int has_last = idx >= 0 && streams[idx].count > 0;

	// if the clock is behind the last entry (e.g. a far-future explicit id), keep the last time part
	if (auto_ms && has_last && ms < streams[idx].last_ms) ms = streams[idx].last_ms;

	if (auto_seq) {
		if (has_last && ms == streams[idx].last_ms)
			seq = streams[idx].last_seq + 1;     // same time part as the last entry: next sequence number
		else
			seq = (ms == 0) ? 1 : 0;             // first entry for this time part (0-0 is not allowed, so 0-1)
	}

	if (ms == 0 && seq == 0) return XADD_ERR_ZERO_ID;

	if (has_last) {
		// must be strictly greater than the last id: bigger ms, or same ms and bigger seq
		struct stream *last = &streams[idx];
		int greater = ms > last->last_ms || (ms == last->last_ms && seq > last->last_seq);
		if (!greater) return XADD_ERR_NOT_GREATER;
	}
	// (a new or empty stream only needs id > 0-0, which was checked above)

	// the id as it will be stored and returned, e.g. "1526919030474-0"
	char idbuf[64];
	int idlen = snprintf(idbuf, sizeof(idbuf), "%llu-%llu", ms, seq);
	if (idlen >= id_out_size) return XADD_ERR_NOMEM;

	// 2. add the entry
	idx = stream_find_or_create(key, key_len);
	if (idx < 0) return XADD_ERR_NOMEM;
	struct stream *s = &streams[idx];

	// make room for one more entry
	if (s->count == s->cap) {
		int new_cap = s->cap == 0 ? 8 : s->cap * 2;
		struct stream_entry *new_entries = realloc(s->entries, new_cap * sizeof(struct stream_entry));
		if (new_entries == NULL) return XADD_ERR_NOMEM;
		s->entries = new_entries;
		s->cap = new_cap;
	}

	// build the entry as copies (the arguments point into the receive buffer)
	struct stream_entry e;
	e.id = malloc(idlen);
	e.id_len = idlen;
	e.fields = calloc(n_fields > 0 ? n_fields : 1, sizeof(char *));   // calloc: all NULL, so a failed build can be freed
	e.field_lens = malloc((n_fields > 0 ? n_fields : 1) * sizeof(int));
	e.n_fields = n_fields;
	e.ms = ms;
	e.seq = seq;

	if (e.id == NULL || e.fields == NULL || e.field_lens == NULL) {
		entry_free(&e);
		return XADD_ERR_NOMEM;
	}
	memcpy(e.id, idbuf, idlen);

	for (int i = 0; i < n_fields; i++) {
		e.fields[i] = malloc(field_lens[i] > 0 ? field_lens[i] : 1);
		if (e.fields[i] == NULL) {
			entry_free(&e);
			return XADD_ERR_NOMEM;
		}
		memcpy(e.fields[i], fields[i], field_lens[i]);
		e.field_lens[i] = field_lens[i];
	}

	s->entries[s->count++] = e;
	s->last_ms = ms;        // remember the newest id for the next validation
	s->last_seq = seq;

	memcpy(id_out, idbuf, idlen);
	*id_out_len = idlen;
	return 0;
}

int stream_exists(const char *key, int key_len) {
	int idx = stream_find(key, key_len);
	return idx >= 0 && streams[idx].count > 0;
}

/* Compares two ids: negative if a < b, 0 if equal, positive if a > b. */
static int cmp_id(unsigned long long ms_a, unsigned long long seq_a,
                  unsigned long long ms_b, unsigned long long seq_b) {
	if (ms_a != ms_b) return ms_a < ms_b ? -1 : 1;
	if (seq_a != seq_b) return seq_a < seq_b ? -1 : 1;
	return 0;
}

/*
 * Parses an XRANGE bound: "-", "+", "<ms>-<seq>" or just "<ms>".
 * A bare "<ms>" gets seq 0 when it is the start of a range and the maximum seq when it is the end.
 * Returns 0 on success, -1 if invalid.
 */
static int parse_bound(const char *s, int len, int is_end, unsigned long long *ms, unsigned long long *seq) {
	if (len == 1 && s[0] == '-') { *ms = 0; *seq = 0; return 0; }
	if (len == 1 && s[0] == '+') { *ms = ULLONG_MAX; *seq = ULLONG_MAX; return 0; }

	int dash = -1;
	for (int i = 0; i < len; i++) {
		if (s[i] == '-') { dash = i; break; }
	}
	if (dash < 0) {
		*seq = is_end ? ULLONG_MAX : 0;
		return parse_digits(s, len, ms);
	}
	if (parse_digits(s, dash, ms) != 0) return -1;
	return parse_digits(s + dash + 1, len - dash - 1, seq);
}

int stream_range(const char *key, int key_len, const char *start, int start_len,
                 const char *end, int end_len, const struct stream_entry **first, int *count) {
	unsigned long long start_ms, start_seq, end_ms, end_seq;
	if (parse_bound(start, start_len, 0, &start_ms, &start_seq) != 0) return -1;
	if (parse_bound(end, end_len, 1, &end_ms, &end_seq) != 0) return -1;

	*first = NULL;
	*count = 0;

	int idx = stream_find(key, key_len);
	if (idx < 0) return 0;                       // no such stream -> empty result
	struct stream *st = &streams[idx];

	// entries are sorted by id: skip the ones before start...
	int i = 0;
	while (i < st->count && cmp_id(st->entries[i].ms, st->entries[i].seq, start_ms, start_seq) < 0) i++;

	// ...then take entries until we pass end
	int n = 0;
	while (i + n < st->count && cmp_id(st->entries[i + n].ms, st->entries[i + n].seq, end_ms, end_seq) <= 0) n++;

	*first = st->entries + i;
	*count = n;
	return 0;
}

int stream_after(const char *key, int key_len, const char *id, int id_len,
                 const struct stream_entry **first, int *count) {
	unsigned long long ms, seq;
	int auto_seq;
	if (parse_id(id, id_len, &ms, &seq, &auto_seq) != 0 || auto_seq) return -1;   // "<ms>-*" makes no sense here

	*first = NULL;
	*count = 0;

	int idx = stream_find(key, key_len);
	if (idx < 0) return 0;                       // no such stream -> nothing newer
	struct stream *st = &streams[idx];

	// entries are sorted by id: skip everything up to and including id
	int i = 0;
	while (i < st->count && cmp_id(st->entries[i].ms, st->entries[i].seq, ms, seq) <= 0) i++;

	*first = st->entries + i;
	*count = st->count - i;
	return 0;
}

int stream_last_id(const char *key, int key_len, char *out, int out_size) {
	unsigned long long ms = 0, seq = 0;       // 0-0 for a missing or empty stream
	int idx = stream_find(key, key_len);
	if (idx >= 0 && streams[idx].count > 0) {
		ms = streams[idx].last_ms;
		seq = streams[idx].last_seq;
	}
	return snprintf(out, out_size, "%llu-%llu", ms, seq);
}