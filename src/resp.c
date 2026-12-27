#include <stdlib.h>
#include <errno.h>
#include <string.h>
#include "resp.h"

/*
 *   *2      -> the array has 2 elements
 *   $4      -> next element is 4 bytes long
 *   ECHO    -> the element itself
 *   $3      -> next element is 3 bytes long
 *   hey     -> the element itself
 */
int parse_resp(char *buf, ssize_t n, char *argv[], int lens[], int max_args) {
	char *p = buf;
	char *end = buf + n;

	if (p >= end || *p != '*') return -1;
	p++;

	char *next;
	long argc = strtol(p, &next, 10);   // read the number after '*'
	if (next == p || argc < 1 || argc > max_args) return -1;
	p = next + 2;                       // skip the "\r\n"

	for (int i = 0; i < argc; i++) {
		if (p >= end || *p != '$') return -1;
		p++;

		long len = strtol(p, &next, 10);   // read the number after '$'
		if (next == p || len < 0) return -1;
		p = next + 2;                      // skip the "\r\n"

		if (p + len + 2 > end) return -1;  // data not fully received
		argv[i] = p;                       // points at the first byte of the argument
		lens[i] = (int) len;
		p += len + 2;                      // skip the data and its trailing "\r\n"
	}
	return (int) argc;
}

int parse_ll(const char *s, int len, long long *out) {
	char num[32];
	if (len <= 0 || len >= (int) sizeof(num)) return -1;
	memcpy(num, s, len);               // args aren't NUL-terminated, so copy first
	num[len] = '\0';

	char *endp;
	errno = 0;
	long long v = strtoll(num, &endp, 10);
	if (errno != 0 || *endp != '\0') return -1;
	*out = v;
	return 0;
}