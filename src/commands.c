#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>   // strncasecmp (commands can be "echo" or "ECHO")
#include <errno.h>
#include <limits.h>
#include <sys/socket.h>

#include "commands.h"
#include "buffer.h"
#include "resp.h"
#include "store.h"
#include "list.h"
#include "blocked.h"
#include "stream.h"
#include "transaction.h"
#include "server_config.h"
#include "replication.h"

// an RDB file with no keys: the snapshot a master sends to a new replica (binary, contains zero bytes)
static const unsigned char empty_rdb[] = {
	0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfa, 0x09, 0x72,
	0x65, 0x64, 0x69, 0x73, 0x2d, 0x76, 0x65, 0x72, 0x05, 0x37, 0x2e, 0x32,
	0x2e, 0x30, 0xfa, 0x0a, 0x72, 0x65, 0x64, 0x69, 0x73, 0x2d, 0x62, 0x69,
	0x74, 0x73, 0xc0, 0x40, 0xfa, 0x05, 0x63, 0x74, 0x69, 0x6d, 0x65, 0xc2,
	0x6d, 0x08, 0xbc, 0x65, 0xfa, 0x08, 0x75, 0x73, 0x65, 0x64, 0x2d, 0x6d,
	0x65, 0x6d, 0xc2, 0xb0, 0xc4, 0x10, 0x00, 0xfa, 0x08, 0x61, 0x6f, 0x66,
	0x2d, 0x62, 0x61, 0x73, 0x65, 0xc0, 0x00, 0xff, 0xf0, 0x6e, 0x3b, 0xfe,
	0xc0, 0xff, 0x5a, 0xa2,
};

/* Upper bound on the bytes write_entry_resp() writes for entry e. */
static size_t entry_resp_cap(const struct stream_entry *e) {
	size_t cap = 64 + e->id_len;
	for (int j = 0; j < e->n_fields; j++) cap += e->field_lens[j] + 24;
	return cap;
}

/* Writes entry e as [id, [field, value, ...]] at out + pos. Returns the new position. */
static size_t write_entry_resp(char *out, size_t pos, size_t cap, const struct stream_entry *e) {
	// each entry is a 2-element array: the id, then the array of field/value strings
	pos += snprintf(out + pos, cap - pos, "*2\r\n$%d\r\n", e->id_len);
	memcpy(out + pos, e->id, e->id_len);
	pos += e->id_len;
	memcpy(out + pos, "\r\n", 2);
	pos += 2;

	pos += snprintf(out + pos, cap - pos, "*%d\r\n", e->n_fields);
	for (int j = 0; j < e->n_fields; j++) {
		pos += snprintf(out + pos, cap - pos, "$%d\r\n", e->field_lens[j]);
		memcpy(out + pos, e->fields[j], e->field_lens[j]);
		pos += e->field_lens[j];
		memcpy(out + pos, "\r\n", 2);
		pos += 2;
	}
	return pos;
}

/*
 * Builds the XREAD reply for n_streams (key, id) pairs: the entries with an id greater than the given one,
 * for every stream that has any. On success returns 0 and sets *reply to a malloc'd buffer (the caller
 * frees it) and *reply_len to its size, or *reply to NULL if none of the streams has anything newer.
 * Returns -1 if an id is invalid, -2 if out of memory.
 */
static int build_xread_reply(char *const keys[], const int key_lens[], char *const ids[], const int id_lens[],
                             int n_streams, char **reply, size_t *reply_len) {
	const struct stream_entry *firsts[MAX_ARGS / 2];
	int counts[MAX_ARGS / 2];
	int with_entries = 0;       // streams that have something newer than their id
	size_t cap = 32;

	*reply = NULL;
	*reply_len = 0;

	for (int k = 0; k < n_streams; k++) {
		firsts[k] = NULL;
		counts[k] = 0;
		if (stream_after(keys[k], key_lens[k], ids[k], id_lens[k], &firsts[k], &counts[k]) != 0) return -1;
		if (counts[k] > 0) {
			with_entries++;
			cap += 64 + key_lens[k];
			for (int e = 0; e < counts[k]; e++) cap += entry_resp_cap(&firsts[k][e]);
		}
	}
	if (with_entries == 0) return 0;

	char *out = malloc(cap);
	if (out == NULL) return -2;

	size_t pos = snprintf(out, cap, "*%d\r\n", with_entries);
	for (int k = 0; k < n_streams; k++) {
		if (counts[k] == 0) continue;      // streams with nothing new are left out

		// [key, [entry, entry, ...]]
		pos += snprintf(out + pos, cap - pos, "*2\r\n$%d\r\n", key_lens[k]);
		memcpy(out + pos, keys[k], key_lens[k]);
		pos += key_lens[k];
		memcpy(out + pos, "\r\n", 2);
		pos += 2;

		pos += snprintf(out + pos, cap - pos, "*%d\r\n", counts[k]);
		for (int e = 0; e < counts[k]; e++) pos = write_entry_resp(out, pos, cap, &firsts[k][e]);
	}

	*reply = out;
	*reply_len = pos;
	return 0;
}

/* Called after an XADD: answers the XREAD clients blocked on this stream that now have something to read. */
static void serve_blocked_xread(const char *key, int key_len) {
	int i = 0;
	while ((i = blocked_find_xread(key, key_len, i)) >= 0) {
		int waiter_fd, n_streams;
		char **keys, **ids;
		int *key_lens, *id_lens;
		blocked_xread_info(i, &waiter_fd, &n_streams, &keys, &key_lens, &ids, &id_lens);

		char *reply;
		size_t reply_len;
		if (build_xread_reply(keys, key_lens, ids, id_lens, n_streams, &reply, &reply_len) == 0 && reply != NULL) {
			send(waiter_fd, reply, reply_len, MSG_NOSIGNAL);
			free(reply);
			blocked_remove_index(i);       // the next waiter now sits at index i, so don't advance
		} else {
			i++;                           // nothing new for this one yet (e.g. a newer id): keep waiting
		}
	}
}

/* Appends the BLPOP reply to ob: a RESP array with the list name and the popped element. */
static void append_blpop_reply(struct outbuf *ob, const char *key, int key_len, const char *elem, int elem_len) {
	char head[48];
	int n = snprintf(head, sizeof(head), "*2\r\n$%d\r\n", key_len);
	buf_append(ob, head, n);
	buf_append(ob, key, key_len);
	buf_append(ob, "\r\n", 2);
	n = snprintf(head, sizeof(head), "$%d\r\n", elem_len);
	buf_append(ob, head, n);
	buf_append(ob, elem, elem_len);
	buf_append(ob, "\r\n", 2);
}

/* Sends the BLPOP reply straight to a client that was blocked waiting for it. */
static void send_blpop_reply(int fd, const char *key, int key_len, const char *elem, int elem_len) {
	struct outbuf ob;
	buf_init(&ob);
	append_blpop_reply(&ob, key, key_len, elem, elem_len);
	if (!ob.failed) send(fd, ob.data, ob.len, MSG_NOSIGNAL);
	buf_free(&ob);
}

/* A pop (including one done for BLPOP) reaches the replica as a plain LPOP, which never blocks. */
static void propagate_lpop(const char *key, int key_len) {
	char *args[] = { "LPOP", (char *) key };
	int arg_lens[] = { 4, key_len };
	replication_propagate(args, arg_lens, 2);
}

/* Called after a push: hands elements to clients blocked on key, longest-waiting first. */
static void serve_blocked_clients(const char *key, int key_len) {
	while (list_len(key, key_len) > 0) {
		int waiter = blocked_pop_waiter(key, key_len);
		if (waiter < 0) break;                         // nobody is waiting on this list

		char *elem;
		int elem_len;
		if (list_lpop(key, key_len, &elem, &elem_len) != 0) break;
		propagate_lpop(key, key_len);
		send_blpop_reply(waiter, key, key_len, elem, elem_len);
		free(elem);
	}
}

void execute_command(int fd, char *argv[], int lens[], int argc, struct outbuf *ob, int can_block) {
	if (argc >= 1 && lens[0] == 4 && strncasecmp(argv[0], "PING", 4) == 0) {
		// PING -> simple string
		const char *pong = "+PONG\r\n";
		buf_append(ob, pong, strlen(pong));

	}
	else if (argc >= 1 && lens[0] == 8 && strncasecmp(argv[0], "REPLCONF", 8) == 0) {
		// REPLCONF: acknowledge the replica handshake.
    	buf_append_str(ob, "+OK\r\n");
	}
	else if (argc == 3 && lens[0] == 5 && strncasecmp(argv[0], "PSYNC", 5) == 0) {
		// PSYNC <replid> <offset> -> "+FULLRESYNC <our replid> 0\r\n"
		// (a new replica sends "? -1", so it always needs a full resynchronization)
		char reply[128];
		int reply_len = snprintf(reply, sizeof(reply), "+FULLRESYNC %s 0\r\n", master_replid);
		buf_append(ob, reply, reply_len);

		// then the snapshot: "$<length>\r\n<bytes>", with no "\r\n" after the bytes
		char head[32];
		int head_len = snprintf(head, sizeof(head), "$%zu\r\n", sizeof(empty_rdb));
		buf_append(ob, head, head_len);
		buf_append(ob, empty_rdb, sizeof(empty_rdb));
		replication_add_replica(fd);   // from now on, send it every write
	}
	 else if (argc >= 2 && lens[0] == 4 && strncasecmp(argv[0], "ECHO", 4) == 0) {
		// ECHO <arg> -> bulk string: $<length>\r\n<data>\r\n
		char out[1100];
		int out_len = snprintf(out, sizeof(out), "$%d\r\n", lens[1]);  // "$3\r\n"
		memcpy(out + out_len, argv[1], lens[1]);                       // "hey"
		out_len += lens[1];
		memcpy(out + out_len, "\r\n", 2);                              // "\r\n"
		out_len += 2;
		buf_append(ob, out, out_len);

	} else if (argc >= 3 && lens[0] == 3 && strncasecmp(argv[0], "SET", 3) == 0) {
		// SET <key> <value> [PX <ms> | EX <seconds>] -> simple string "+OK\r\n"
		long long ttl_ms = 0;          // 0 = no expiry
		const char *err = NULL;

		// parse the optional arguments that follow the value
		for (int j = 3; j < argc && err == NULL; j++) {
			int is_px = lens[j] == 2 && strncasecmp(argv[j], "PX", 2) == 0;
			int is_ex = lens[j] == 2 && strncasecmp(argv[j], "EX", 2) == 0;

			if ((is_px || is_ex) && j + 1 < argc) {
				// the argument isn't NUL-terminated, so copy it before strtoll
				char num[32];
				if (lens[j + 1] <= 0 || lens[j + 1] >= (int) sizeof(num)) {
					err = "-ERR value is not an integer or out of range\r\n";
					break;
				}
				memcpy(num, argv[j + 1], lens[j + 1]);
				num[lens[j + 1]] = '\0';

				char *endp;
				errno = 0;
				long long v = strtoll(num, &endp, 10);
				if (errno != 0 || *endp != '\0') {
					err = "-ERR value is not an integer or out of range\r\n";
				} else if (v <= 0 || (is_ex && v > LLONG_MAX / 1000)) {
					err = "-ERR invalid expire time in 'set' command\r\n";
				} else {
					ttl_ms = is_ex ? v * 1000 : v;
				}
				j++;   // skip the number we just consumed
			} else {
				err = "-ERR syntax error\r\n";
			}
		}

		if (err != NULL) {
			buf_append(ob, err, strlen(err));
		} else if (kv_set(argv[1], lens[1], argv[2], lens[2], ttl_ms) == 0) {
			txn_key_modified(argv[1], lens[1]);   // clients watching this key must abort
			replication_propagate(argv, lens, argc);
			const char *ok = "+OK\r\n";
			buf_append(ob, ok, strlen(ok));
		} else {
			const char *oom = "-ERR out of memory\r\n";
			buf_append(ob, oom, strlen(oom));
		}

	} else if (argc >= 2 && lens[0] == 3 && strncasecmp(argv[0], "GET", 3) == 0) {
		// GET <key> -> bulk string with the value, or null bulk string "$-1\r\n"
		const char *value;
		int value_len;
		if (kv_get(argv[1], lens[1], &value, &value_len) != 0) {
			// missing or expired
			const char *null_bulk = "$-1\r\n";
			buf_append(ob, null_bulk, strlen(null_bulk));
		} else {
			char out[1100];
			int out_len = snprintf(out, sizeof(out), "$%d\r\n", value_len);
			memcpy(out + out_len, value, value_len);
			out_len += value_len;
			memcpy(out + out_len, "\r\n", 2);
			out_len += 2;
			buf_append(ob, out, out_len);
		}

	} else if (argc >= 3 && lens[0] == 5 && strncasecmp(argv[0], "RPUSH", 5) == 0) {
		// RPUSH <key> <element> [element ...] -> integer: list length after appending
		int new_len = list_rpush(argv[1], lens[1], &argv[2], &lens[2], argc - 2);
		if (new_len < 0) {
			const char *oom = "-ERR out of memory\r\n";
			buf_append(ob, oom, strlen(oom));
		} else {
			char out[32];
			int out_len = snprintf(out, sizeof(out), ":%d\r\n", new_len);
			buf_append(ob, out, out_len);
			txn_key_modified(argv[1], lens[1]);   // clients watching this key must abort
			replication_propagate(argv, lens, argc);
			serve_blocked_clients(argv[1], lens[1]);   // wake clients blocked on this list
		}

	} else if (argc >= 3 && lens[0] == 5 && strncasecmp(argv[0], "LPUSH", 5) == 0) {
		// LPUSH <key> <element> [element ...] -> integer: list length after prepending
		int new_len = list_lpush(argv[1], lens[1], &argv[2], &lens[2], argc - 2);
		if (new_len < 0) {
			const char *oom = "-ERR out of memory\r\n";
			buf_append(ob, oom, strlen(oom));
		} else {
			char out[32];
			int out_len = snprintf(out, sizeof(out), ":%d\r\n", new_len);
			buf_append(ob, out, out_len);
			txn_key_modified(argv[1], lens[1]);   // clients watching this key must abort
			replication_propagate(argv, lens, argc);
			serve_blocked_clients(argv[1], lens[1]);   // wake clients blocked on this list
		}

	} else if (argc >= 2 && lens[0] == 4 && strncasecmp(argv[0], "LLEN", 4) == 0) {
		// LLEN <key> -> integer: number of elements (0 if the list doesn't exist)
		char out[32];
		int out_len = snprintf(out, sizeof(out), ":%d\r\n", list_len(argv[1], lens[1]));
		buf_append(ob, out, out_len);

	} else if (argc == 2 && lens[0] == 4 && strncasecmp(argv[0], "LPOP", 4) == 0) {
		// LPOP <key> -> bulk string with the removed element, or null bulk string
		char *elem;
		int elem_len;
		if (list_lpop(argv[1], lens[1], &elem, &elem_len) != 0) {
			const char *null_bulk = "$-1\r\n";
			buf_append(ob, null_bulk, strlen(null_bulk));
		} else {
			txn_key_modified(argv[1], lens[1]);   // the list changed
			replication_propagate(argv, lens, argc);
			char *out = malloc(elem_len + 32);
			if (out == NULL) {
				const char *oom = "-ERR out of memory\r\n";
				buf_append(ob, oom, strlen(oom));
			} else {
				int out_len = snprintf(out, elem_len + 32, "$%d\r\n", elem_len);
				memcpy(out + out_len, elem, elem_len);
				out_len += elem_len;
				memcpy(out + out_len, "\r\n", 2);
				out_len += 2;
				buf_append(ob, out, out_len);
				free(out);
			}
			free(elem);   // the list gave us ownership of this element
		}

	} else if (argc >= 3 && lens[0] == 4 && strncasecmp(argv[0], "LPOP", 4) == 0) {
		// LPOP <key> <count> -> RESP array of the removed elements
		long long count;
		if (parse_ll(argv[2], lens[2], &count) != 0 || count < 0) {
			const char *err = "-ERR value is out of range, must be positive\r\n";
			buf_append(ob, err, strlen(err));
		} else {
			char **elems = NULL;
			int *elem_lens = NULL;
			int n = list_lpop_n(argv[1], lens[1], count, &elems, &elem_lens);
			if (n > 0) {   // something was removed
				txn_key_modified(argv[1], lens[1]);
				replication_propagate(argv, lens, argc);
			}

			if (n == -1) {
				// list missing or empty
				const char *null_bulk = "$-1\r\n";
				buf_append(ob, null_bulk, strlen(null_bulk));
			} else if (n == -2) {
				const char *oom = "-ERR out of memory\r\n";
				buf_append(ob, oom, strlen(oom));
			} else {
				// "*<n>\r\n" followed by each element as "$<len>\r\n<data>\r\n"
				size_t cap = 32;
				for (int k = 0; k < n; k++) cap += elem_lens[k] + 32;
				char *out = malloc(cap);
				if (out == NULL) {
					const char *oom = "-ERR out of memory\r\n";
					buf_append(ob, oom, strlen(oom));
				} else {
					size_t out_len = snprintf(out, cap, "*%d\r\n", n);
					for (int k = 0; k < n; k++) {
						out_len += snprintf(out + out_len, cap - out_len, "$%d\r\n", elem_lens[k]);
						memcpy(out + out_len, elems[k], elem_lens[k]);
						out_len += elem_lens[k];
						memcpy(out + out_len, "\r\n", 2);
						out_len += 2;
					}
					buf_append(ob, out, out_len);
					free(out);
				}
				// the list gave us ownership of the removed elements
				for (int k = 0; k < n; k++) free(elems[k]);
				free(elems);
				free(elem_lens);
			}
		}

	} else if (argc == 3 && lens[0] == 5 && strncasecmp(argv[0], "BLPOP", 5) == 0) {
		// BLPOP <key> <timeout> -> [key, element], or blocks until one is available
		const char *err = NULL;
		double timeout_s = 0;

		// the timeout (in seconds) can be a decimal like 0.5; the argument isn't NUL-terminated
		char tbuf[32];
		if (lens[2] <= 0 || lens[2] >= (int) sizeof(tbuf)) {
			err = "-ERR timeout is not a float or out of range\r\n";
		} else {
			memcpy(tbuf, argv[2], lens[2]);
			tbuf[lens[2]] = '\0';
			char *endp;
			timeout_s = strtod(tbuf, &endp);
			if (*endp != '\0') err = "-ERR timeout is not a float or out of range\r\n";
			else if (timeout_s < 0) err = "-ERR timeout is negative\r\n";
		}

		if (err != NULL) {
			buf_append(ob, err, strlen(err));
		} else {
			char *elem;
			int elem_len;
			if (list_lpop(argv[1], lens[1], &elem, &elem_len) == 0) {
				// an element is available: no need to block
				txn_key_modified(argv[1], lens[1]);
				propagate_lpop(argv[1], lens[1]);
				append_blpop_reply(ob, argv[1], lens[1], elem, elem_len);
				free(elem);
			} else if (!can_block) {
				// inside a transaction nothing may block: answer as if the timeout had already passed
				buf_append_str(ob, "*-1\r\n");
			} else {
				// empty or missing list: block this client, send nothing yet
				if (timeout_s > 1e9) timeout_s = 1e9;   // avoid overflow in the conversion below
				long long deadline = timeout_s > 0 ? now_ms() + (long long) (timeout_s * 1000) : 0;
				if (blocked_add(fd, argv[1], lens[1], deadline) != 0) {
					const char *oom = "-ERR too many blocked clients\r\n";
					buf_append(ob, oom, strlen(oom));
				}
			}
		}

	} else if (argc >= 2 && lens[0] == 4 && strncasecmp(argv[0], "TYPE", 4) == 0) {
		// TYPE <key> -> simple string with the type of the value, or "none"
		const char *value;
		int value_len;
		const char *reply;
		if (kv_get(argv[1], lens[1], &value, &value_len) == 0)
			reply = "+string\r\n";
		else if (list_len(argv[1], lens[1]) > 0)     // an empty list counts as a missing key
			reply = "+list\r\n";
		else if (stream_exists(argv[1], lens[1]))
			reply = "+stream\r\n";
		else
			reply = "+none\r\n";
		buf_append(ob, reply, strlen(reply));

	} else if (argc >= 4 && lens[0] == 4 && strncasecmp(argv[0], "XADD", 4) == 0) {
		// XADD <key> <id> <field> <value> [<field> <value> ...] -> bulk string with the entry id
		if ((argc - 3) % 2 != 0) {
			// field/value arguments must come in pairs
			const char *err = "-ERR wrong number of arguments for 'xadd' command\r\n";
			buf_append(ob, err, strlen(err));
		} else {
			char id_out[64];       // the id that was stored (it may have been auto-generated)
			int id_out_len = 0;
			int rc = stream_xadd(argv[1], lens[1], argv[2], lens[2], &argv[3], &lens[3], argc - 3,
			                     id_out, sizeof(id_out), &id_out_len);
			if (rc == XADD_ERR_NOT_GREATER) {
				const char *err = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
				buf_append(ob, err, strlen(err));
			} else if (rc == XADD_ERR_ZERO_ID) {
				const char *err = "-ERR The ID specified in XADD must be greater than 0-0\r\n";
				buf_append(ob, err, strlen(err));
			} else if (rc == XADD_ERR_BAD_ID) {
				const char *err = "-ERR Invalid stream ID specified as stream command argument\r\n";
				buf_append(ob, err, strlen(err));
			} else if (rc != 0) {
				const char *oom = "-ERR out of memory\r\n";
				buf_append(ob, oom, strlen(oom));
			} else {
				// reply with the stored id as a bulk string
				char out[128];
				int out_len = snprintf(out, sizeof(out), "$%d\r\n", id_out_len);
				memcpy(out + out_len, id_out, id_out_len);
				out_len += id_out_len;
				memcpy(out + out_len, "\r\n", 2);
				out_len += 2;
				buf_append(ob, out, out_len);
				txn_key_modified(argv[1], lens[1]);   // clients watching this stream must abort
				// send the id that was stored, so a "*" id is the same on the replica
				argv[2] = id_out;
				lens[2] = id_out_len;
				replication_propagate(argv, lens, argc);
				serve_blocked_xread(argv[1], lens[1]);   // wake XREAD clients blocked on this stream
			}
		}

	} else if (argc == 4 && lens[0] == 6 && strncasecmp(argv[0], "XRANGE", 6) == 0) {
		// XRANGE <key> <start> <end> -> array of [id, [field, value, ...]] entries
		const struct stream_entry *entries = NULL;
		int count = 0;
		if (stream_range(argv[1], lens[1], argv[2], lens[2], argv[3], lens[3], &entries, &count) != 0) {
			const char *err = "-ERR Invalid stream ID specified as stream command argument\r\n";
			buf_append(ob, err, strlen(err));
		} else {
			// size the reply: every number prefix ("*2\r\n", "$15\r\n", ...) stays well under 64 bytes per entry
			size_t cap = 32;
			for (int k = 0; k < count; k++) cap += entry_resp_cap(&entries[k]);
			char *out = malloc(cap);
			if (out == NULL) {
				const char *oom = "-ERR out of memory\r\n";
				buf_append(ob, oom, strlen(oom));
			} else {
				size_t pos = snprintf(out, cap, "*%d\r\n", count);       // "*0\r\n" if empty
				for (int k = 0; k < count; k++) pos = write_entry_resp(out, pos, cap, &entries[k]);
				buf_append(ob, out, pos);
				free(out);
			}
		}

	} else if (argc >= 4 && lens[0] == 5 && strncasecmp(argv[0], "XREAD", 5) == 0) {
		// XREAD [BLOCK <ms>] STREAMS <key> [<key> ...] <id> [<id> ...]
		// -> entries with an id greater than <id>; with BLOCK, waits for some if there are none
		const char *err = NULL;
		long long block_ms = -1;     // -1 = don't block
		int pos = 1;                 // index of the STREAMS argument

		if (lens[1] == 5 && strncasecmp(argv[1], "BLOCK", 5) == 0) {
			if (argc < 5) err = "-ERR syntax error\r\n";
			else if (parse_ll(argv[2], lens[2], &block_ms) != 0) err = "-ERR timeout is not an integer or out of range\r\n";
			else if (block_ms < 0) err = "-ERR timeout is negative\r\n";
			pos = 3;
		}
		if (err == NULL && (pos >= argc || lens[pos] != 7 || strncasecmp(argv[pos], "STREAMS", 7) != 0))
			err = "-ERR syntax error\r\n";

		// after STREAMS come all the keys, then one id per key
		int rest = argc - pos - 1;
		if (err == NULL && (rest < 2 || rest % 2 != 0))
			err = "-ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.\r\n";

		if (err != NULL) {
			buf_append(ob, err, strlen(err));
		} else {
			int n_streams = rest / 2;
			char **keys = &argv[pos + 1];
			int *key_lens = &lens[pos + 1];
			char **ids = &argv[pos + 1 + n_streams];
			int *id_lens = &lens[pos + 1 + n_streams];

			// "$" means "only entries added after now": swap it for the stream's current last id.
			// The blocked client keeps that resolved id, so later XADDs are compared against it.
			char id_bufs[MAX_ARGS / 2][48];
			char *resolved_ids[MAX_ARGS / 2];
			int resolved_lens[MAX_ARGS / 2];
			for (int k = 0; k < n_streams; k++) {
				if (id_lens[k] == 1 && ids[k][0] == '$') {
					resolved_lens[k] = stream_last_id(keys[k], key_lens[k], id_bufs[k], sizeof(id_bufs[k]));
					resolved_ids[k] = id_bufs[k];
				} else {
					resolved_ids[k] = ids[k];
					resolved_lens[k] = id_lens[k];
				}
			}

			char *reply;
			size_t reply_len;
			int rc = build_xread_reply(keys, key_lens, resolved_ids, resolved_lens, n_streams, &reply, &reply_len);

			if (rc == -1) {
				const char *bad = "-ERR Invalid stream ID specified as stream command argument\r\n";
				buf_append(ob, bad, strlen(bad));
			} else if (rc != 0) {
				const char *oom = "-ERR out of memory\r\n";
				buf_append(ob, oom, strlen(oom));
			} else if (reply != NULL) {
				// there are entries already: answer right away
				buf_append(ob, reply, reply_len);
				free(reply);
			} else if (block_ms < 0 || !can_block) {
				// no BLOCK and nothing new -> null array
				const char *null_array = "*-1\r\n";
				buf_append(ob, null_array, strlen(null_array));
			} else {
				// BLOCK and nothing new: park this client, send nothing yet (0 = wait forever)
				long long deadline = block_ms > 0 ? now_ms() + block_ms : 0;
				if (blocked_add_xread(fd, n_streams, keys, key_lens, resolved_ids, resolved_lens, deadline) != 0) {
					const char *oom = "-ERR too many blocked clients\r\n";
					buf_append(ob, oom, strlen(oom));
				}
			}
		}

	} else if (argc == 2 && lens[0] == 4 && strncasecmp(argv[0], "INCR", 4) == 0) {
		// INCR <key> -> integer: the new value
		long long value;
		int rc = kv_incr(argv[1], lens[1], &value);
		if (rc == 0) {
			txn_key_modified(argv[1], lens[1]);   // clients watching this key must abort
			replication_propagate(argv, lens, argc);
			char out[32];
			int out_len = snprintf(out, sizeof(out), ":%lld\r\n", value);
			buf_append(ob, out, out_len);
		} else {
			const char *err = rc == -1 ? "-ERR value is not an integer or out of range\r\n"
			                : rc == -2 ? "-ERR increment or decrement would overflow\r\n"
			                           : "-ERR out of memory\r\n";
			buf_append(ob, err, strlen(err));
		}

	} else if (argc >= 4 && lens[0] == 6 && strncasecmp(argv[0], "LRANGE", 6) == 0) {
		// LRANGE <key> <start> <stop> -> RESP array of bulk strings
		long long start, stop;
		if (parse_ll(argv[2], lens[2], &start) != 0 || parse_ll(argv[3], lens[3], &stop) != 0) {
			const char *err = "-ERR value is not an integer or out of range\r\n";
			buf_append(ob, err, strlen(err));
		} else {
			char **items = NULL;
			int *item_lens = NULL;
			int count = list_range(argv[1], lens[1], start, stop, &items, &item_lens);

			// size the reply: "*<count>\r\n" + for each item "$<len>\r\n<data>\r\n"
			size_t cap = 32;
			for (int k = 0; k < count; k++) cap += item_lens[k] + 32;
			char *out = malloc(cap);
			if (out == NULL) {
				const char *oom = "-ERR out of memory\r\n";
				buf_append(ob, oom, strlen(oom));
			} else {
				size_t out_len = snprintf(out, cap, "*%d\r\n", count);   // "*0\r\n" if empty
				for (int k = 0; k < count; k++) {
					out_len += snprintf(out + out_len, cap - out_len, "$%d\r\n", item_lens[k]);
					memcpy(out + out_len, items[k], item_lens[k]);
					out_len += item_lens[k];
					memcpy(out + out_len, "\r\n", 2);
					out_len += 2;
				}
				buf_append(ob, out, out_len);
				free(out);
			}
		}

	} else if (argc == 3 && lens[0] == 4 && strncasecmp(argv[0], "WAIT", 4) == 0) {
		// WAIT <numreplicas> <timeout> -> integer: replicas that have acknowledged all previous writes
		long long needed, timeout_ms;
		if (parse_ll(argv[1], lens[1], &needed) != 0 || parse_ll(argv[2], lens[2], &timeout_ms) != 0 || timeout_ms < 0)
			buf_append_str(ob, "-ERR value is not an integer or out of range\r\n");
		else
			replication_wait(fd, needed, timeout_ms, ob, can_block);   // may block: then nothing is appended

	} else if (argc == 3 && lens[0] == 6 && strncasecmp(argv[0], "CONFIG", 6) == 0
	           && lens[1] == 3 && strncasecmp(argv[1], "GET", 3) == 0) {
		// CONFIG GET <name> -> [name, value], or an empty array for a name we don't have
		const char *name = NULL, *value = NULL;
		if (lens[2] == 3 && strncasecmp(argv[2], "dir", 3) == 0) {
			name = "dir";
			value = config_dir;
		} else if (lens[2] == 10 && strncasecmp(argv[2], "dbfilename", 10) == 0) {
			name = "dbfilename";
			value = config_dbfilename;
		}

		if (name == NULL) {
			buf_append_str(ob, "*0\r\n");
		} else {
			char head[64];
			int n = snprintf(head, sizeof(head), "*2\r\n$%zu\r\n%s\r\n$%zu\r\n", strlen(name), name, strlen(value));
			buf_append(ob, head, n);
			buf_append_str(ob, value);
			buf_append_str(ob, "\r\n");
		}

	} else if (argc == 2 && lens[0] == 4 && strncasecmp(argv[0], "KEYS", 4) == 0
	           && lens[1] == 1 && argv[1][0] == '*') {
		// KEYS * -> array of all keys (collected first, because the array starts with their number)
		struct outbuf keys;
		buf_init(&keys);
		int found = 0;
		for (int i = 0; i < kv_count(); i++) {
			const char *key;
			int key_len;
			if (kv_key_at(i, &key, &key_len) != 0) continue;   // expired
			char head[32];
			int n = snprintf(head, sizeof(head), "$%d\r\n", key_len);
			buf_append(&keys, head, n);
			buf_append(&keys, key, key_len);
			buf_append_str(&keys, "\r\n");
			found++;
		}
		char head[32];
		int n = snprintf(head, sizeof(head), "*%d\r\n", found);
		buf_append(ob, head, n);
		buf_append(ob, keys.data, keys.len);
		if (keys.failed) ob->failed = 1;
		buf_free(&keys);

	} else if (argc >= 2 && lens[0] == 5 && strncasecmp(argv[0], "WATCH", 5) == 0) {
		// WATCH <key> [<key> ...] -> "+OK\r\n", and remember the keys for this client
		// (WATCH inside a transaction never gets here: main.c rejects it)
		// (the keys are only recorded so far: checking them and aborting EXEC come in later stages)
		int failed = 0;
		for (int k = 1; k < argc && !failed; k++) {
			if (txn_watch(fd, argv[k], lens[k]) != 0) failed = 1;
		}
		if (failed)
			buf_append_str(ob, "-ERR out of memory\r\n");
		else
			buf_append_str(ob, "+OK\r\n");

	} else if (argc == 1 && lens[0] == 7 && strncasecmp(argv[0], "UNWATCH", 7) == 0) {
		// UNWATCH -> "+OK\r\n", always (even if nothing was watched)
		txn_unwatch(fd);
		buf_append_str(ob, "+OK\r\n");

	} else if (argc >= 1 && argc <= 2 && lens[0] == 4 && strncasecmp(argv[0], "INFO", 4) == 0) {
		// INFO [section] -> bulk string of "key:value" lines
		// Only the replication section exists so far (and it is also what a bare INFO returns);
		// any other section is answered with an empty string, as Redis does for a section it doesn't know.
		int replication = argc == 1 || (lens[1] == 11 && strncasecmp(argv[1], "replication", 11) == 0);
		char text[512];
		if (!replication)
			text[0] = '\0';
		else if (is_replica)
			snprintf(text, sizeof(text), "# Replication\r\nrole:slave\r\n");
		else
			snprintf(text, sizeof(text),
			         "# Replication\r\nrole:master\r\nmaster_replid:%s\r\nmaster_repl_offset:%lld\r\n",
			         master_replid, master_repl_offset);

		char head[32];
		int head_len = snprintf(head, sizeof(head), "$%zu\r\n", strlen(text));
		buf_append(ob, head, head_len);
		buf_append_str(ob, text);
		buf_append(ob, "\r\n", 2);

	} else {
		// anything else -> RESP error
		const char *err = "-ERR unknown command\r\n";
		buf_append(ob, err, strlen(err));
	}
}