#include <stdlib.h>
#include <string.h>
#include "buffer.h"

void buf_init(struct outbuf *b) {
	b->data = NULL;
	b->len = 0;
	b->cap = 0;
	b->failed = 0;
}

void buf_append(struct outbuf *b, const void *data, size_t n) {
	if (b->failed || n == 0) return;

	if (b->len + n > b->cap) {
		size_t new_cap = b->cap == 0 ? 256 : b->cap;
		while (new_cap < b->len + n) new_cap *= 2;

		char *new_data = realloc(b->data, new_cap);
		if (new_data == NULL) {
			b->failed = 1;
			return;
		}
		b->data = new_data;
		b->cap = new_cap;
	}
	memcpy(b->data + b->len, data, n);
	b->len += n;
}

void buf_append_str(struct outbuf *b, const char *s) {
	buf_append(b, s, strlen(s));
}

void buf_free(struct outbuf *b) {
	free(b->data);
	buf_init(b);
}