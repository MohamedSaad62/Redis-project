#ifndef RESP_H
#define RESP_H

#include <sys/types.h>

/*
 * Parse a RESP array of bulk strings, e.g. *2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n
 *
 * Fills argv[i] with a pointer INTO buf (no copy) and lens[i] with its length.
 * Returns the number of arguments, or -1 if the data is not a valid/complete command.
 */
int parse_resp(char *buf, ssize_t n, char *argv[], int lens[], int max_args);

/*
 * Parses a (non-NUL-terminated) argument as a signed integer.
 * Returns 0 and fills *out on success, -1 if it isn't a valid integer.
 */
int parse_ll(const char *s, int len, long long *out);

#endif