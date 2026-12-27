#ifndef BUFFER_H
#define BUFFER_H

#include <stddef.h>

/*
 * A growable byte buffer that collects the reply to a command, so the reply can be sent in one go
 * (or, for EXEC, joined with the replies of the other queued commands).
 */
struct outbuf {
	char *data;
	size_t len;
	size_t cap;
	int failed;       // set to 1 if memory ran out: the content is then incomplete and must not be sent
};

void buf_init(struct outbuf *b);

/* Appends n bytes. */
void buf_append(struct outbuf *b, const void *data, size_t n);

/* Appends a NUL-terminated string (without its terminator). */
void buf_append_str(struct outbuf *b, const char *s);

void buf_free(struct outbuf *b);

#endif