#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "rdb.h"
#include "store.h"

// how far we are in the file; every read checks that enough bytes are left
struct reader {
	const unsigned char *p;
	const unsigned char *end;
};

static int read_byte(struct reader *r) {
	return r->p < r->end ? *r->p++ : -1;
}

/* Reads n bytes as a little-endian number. */
static int read_le(struct reader *r, int n, unsigned long long *out) {
	if (r->end - r->p < n) return -1;
	*out = 0;
	for (int i = 0; i < n; i++) *out |= (unsigned long long) r->p[i] << (8 * i);
	r->p += n;
	return 0;
}

/*
 * Reads a size-encoded value. If the first two bits are 11, it is not a size but a special string
 * format: *special is set to 1 and *out to the remaining 6 bits.
 */
static int read_size(struct reader *r, unsigned long long *out, int *special) {
	int first = read_byte(r);
	if (first < 0) return -1;
	*special = 0;

	switch (first >> 6) {
	case 0:                                    // 6-bit size
		*out = first & 0x3F;
		return 0;
	case 1: {                                  // 14-bit size, big-endian
		int second = read_byte(r);
		if (second < 0) return -1;
		*out = ((first & 0x3F) << 8) | second;
		return 0;
	}
	case 2:                                    // 4-byte size, big-endian
		if (r->end - r->p < 4) return -1;
		*out = 0;
		for (int i = 0; i < 4; i++) *out = (*out << 8) | *r->p++;
		return 0;
	default:
		*special = 1;
		*out = first & 0x3F;
		return 0;
	}
}

/*
 * Reads a string-encoded value. *s points into the file, or into num (at least 16 bytes)
 * when the string was stored as an integer.
 */
static int read_string(struct reader *r, const char **s, int *len, char *num) {
	unsigned long long size, v;
	int special;
	if (read_size(r, &size, &special) != 0) return -1;

	if (!special) {
		if (size > (unsigned long long) (r->end - r->p)) return -1;
		*s = (const char *) r->p;
		*len = (int) size;
		r->p += size;
		return 0;
	}

	long long value;
	if (size == 0 && read_le(r, 1, &v) == 0) value = (signed char) v;        // C0: 8-bit integer
	else if (size == 1 && read_le(r, 2, &v) == 0) value = (short) v;         // C1: 16-bit integer
	else if (size == 2 && read_le(r, 4, &v) == 0) value = (int) v;           // C2: 32-bit integer
	else return -1;                                                          // C3 (compressed): unsupported
	*len = snprintf(num, 16, "%lld", value);
	*s = num;
	return 0;
}

/* Current Unix time in ms: expiry times in the file are wall clock times. */
static long long unix_now_ms(void) {
	struct timespec ts;
	clock_gettime(CLOCK_REALTIME, &ts);
	return (long long) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Walks through the sections that follow the header. Returns -1 on anything it can't read. */
static int parse_sections(struct reader *r) {
	long long expires = 0;          // expiry of the next key (Unix ms), 0 = none
	char knum[16], vnum[16];
	const char *key, *value;
	int key_len, value_len, special;
	unsigned long long n;

	while (1) {
		int op = read_byte(r);
		switch (op) {
		case 0xFF:                  // end of file (the checksum is not verified)
			return 0;
		case 0xFA:                  // metadata: name and value, both ignored
			if (read_string(r, &key, &key_len, knum) != 0) return -1;
			if (read_string(r, &value, &value_len, vnum) != 0) return -1;
			break;
		case 0xFE:                  // database index
			if (read_size(r, &n, &special) != 0) return -1;
			break;
		case 0xFB:                  // the two hash table sizes
			if (read_size(r, &n, &special) != 0 || read_size(r, &n, &special) != 0) return -1;
			break;
		case 0xFC:                  // expiry in ms
			if (read_le(r, 8, &n) != 0) return -1;
			expires = (long long) n;
			break;
		case 0xFD:                  // expiry in seconds
			if (read_le(r, 4, &n) != 0) return -1;
			expires = (long long) n * 1000;
			break;
		case 0x00: {                // a string key and its value
			if (read_string(r, &key, &key_len, knum) != 0) return -1;
			if (read_string(r, &value, &value_len, vnum) != 0) return -1;

			long long ttl = expires == 0 ? 0 : expires - unix_now_ms();
			if (expires == 0 || ttl > 0) {       // already expired keys are not loaded
				if (kv_set(key, key_len, value, value_len, ttl) != 0) return -1;
			}
			expires = 0;
			break;
		}
		default:                    // unknown value type, or the file ended early
			return -1;
		}
	}
}

void rdb_load(const char *dir, const char *filename) {
	char path[1024];
	int n = snprintf(path, sizeof(path), "%s/%s", dir, filename);
	if (n < 0 || n >= (int) sizeof(path)) return;

	FILE *f = fopen(path, "rb");
	if (f == NULL) return;          // no file: start with an empty database

	// read the whole file into memory
	unsigned char *data = NULL;
	long size = -1;
	if (fseek(f, 0, SEEK_END) == 0) size = ftell(f);
	if (size >= 9 && fseek(f, 0, SEEK_SET) == 0) data = malloc(size);

	if (data != NULL && fread(data, 1, size, f) == (size_t) size && memcmp(data, "REDIS", 5) == 0) {
		struct reader r = { data + 9, data + size };    // skip "REDIS" and the 4-digit version
		if (parse_sections(&r) != 0)
			printf("Could not read all of %s\n", path);
	}
	free(data);
	fclose(f);
}