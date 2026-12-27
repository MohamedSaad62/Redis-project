#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <stdio.h>
#include <errno.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/time.h>
#include "replication.h"
#include "server_config.h"
#include "buffer.h"
#include "commands.h"
#include "resp.h"
#include "store.h"

int master_link_fd = -1;

// ---------------- master side ----------------

#define MAX_REPLICAS 100
#define MAX_WAITERS 100

// Offsets count the bytes of the master's replication stream (master_repl_offset).
struct replica {
	int fd;
	long long base;    // master offset when it joined: its own offset counts from 0 there
	long long acked;   // master offset it has confirmed
};

// a client blocked in WAIT
struct waiter {
	int fd;
	long long needed;     // number of replicas it asked for
	long long target;     // offset those replicas must have reached
	long long deadline;   // in ms (see now_ms), 0 = wait forever
};

static struct replica replicas[MAX_REPLICAS];
static int replica_count = 0;
static struct waiter waiters[MAX_WAITERS];
static int waiter_count = 0;
static long long last_write_offset = 0;   // master offset right after the latest write

static int replica_find(int fd) {
	for (int i = 0; i < replica_count; i++)
		if (replicas[i].fd == fd) return i;
	return -1;
}

int replication_is_replica(int fd) {
	return replica_find(fd) >= 0;
}

static void replica_drop(int fd) {
	int i = replica_find(fd);
	if (i >= 0) replicas[i] = replicas[--replica_count];
}

/* Called when a connection closes: it may have been a replica or a client blocked in WAIT. */
void replication_remove_replica(int fd) {
	replica_drop(fd);
	for (int i = waiter_count - 1; i >= 0; i--)
		if (waiters[i].fd == fd) waiters[i] = waiters[--waiter_count];
}

void replication_add_replica(int fd) {
	replica_drop(fd);
	if (replica_count >= MAX_REPLICAS) return;
	replicas[replica_count].fd = fd;
	replicas[replica_count].base = master_repl_offset;
	replicas[replica_count].acked = master_repl_offset;
	replica_count++;
}

/* Encodes a command as a RESP array, sends it to every replica and advances the master offset. */
static void send_to_replicas(char *const argv[], const int lens[], int argc) {
	if (replica_count == 0) return;

	struct outbuf ob;
	buf_init(&ob);
	char head[32];
	int n = snprintf(head, sizeof(head), "*%d\r\n", argc);
	buf_append(&ob, head, n);
	for (int i = 0; i < argc; i++) {
		n = snprintf(head, sizeof(head), "$%d\r\n", lens[i]);
		buf_append(&ob, head, n);
		buf_append(&ob, argv[i], lens[i]);
		buf_append(&ob, "\r\n", 2);
	}

	if (!ob.failed) {
		master_repl_offset += (long long) ob.len;
		// backwards, because a failed replica is removed from the array
		for (int r = replica_count - 1; r >= 0; r--) {
			size_t sent = 0;
			while (sent < ob.len) {
				ssize_t w = send(replicas[r].fd, ob.data + sent, ob.len - sent, MSG_NOSIGNAL);
				if (w <= 0) break;
				sent += (size_t) w;
			}
			if (sent < ob.len) replica_drop(replicas[r].fd);
		}
	}
	buf_free(&ob);
}

void replication_propagate(char *const argv[], const int lens[], int argc) {
	send_to_replicas(argv, lens, argc);
	last_write_offset = master_repl_offset;
}

static int count_acked(long long target) {
	int count = 0;
	for (int i = 0; i < replica_count; i++)
		if (replicas[i].acked >= target) count++;
	return count;
}

static void reply_count(int fd, int count) {
	char out[32];
	int len = snprintf(out, sizeof(out), ":%d\r\n", count);
	send(fd, out, len, MSG_NOSIGNAL);
}

void replication_wait(int fd, long long needed, long long timeout_ms, struct outbuf *ob, int can_block) {
	long long target = last_write_offset;
	int count = count_acked(target);

	// answer right away if enough replicas are already there (or if blocking isn't possible)
	if (count >= needed || count == replica_count || !can_block || waiter_count >= MAX_WAITERS) {
		char out[32];
		int len = snprintf(out, sizeof(out), ":%d\r\n", count);
		buf_append(ob, out, len);
		return;
	}

	struct waiter *w = &waiters[waiter_count++];
	w->fd = fd;
	w->needed = needed;
	w->target = target;
	w->deadline = timeout_ms > 0 ? now_ms() + timeout_ms : 0;

	// ask the replicas how far they are; their ACKs arrive through replication_read_acks
	char *args[] = { "REPLCONF", "GETACK", "*" };
	int arg_lens[] = { 8, 6, 1 };
	send_to_replicas(args, arg_lens, 3);
}

/* Handles the bytes a replica sent: one or more "REPLCONF ACK <offset>" commands. No reply. */
void replication_read_acks(int fd, const char *data, size_t len) {
	int r = replica_find(fd);
	char buf[1025];
	if (r < 0 || len >= sizeof(buf)) return;
	memcpy(buf, data, len);
	buf[len] = '\0';

	size_t done = 0;
	while (done < len) {
		char *argv[MAX_ARGS];
		int lens[MAX_ARGS];
		int argc = parse_resp(buf + done, len - done, argv, lens, MAX_ARGS);
		if (argc < 0) break;

		long long offset;
		if (argc == 3 && lens[1] == 3 && strncasecmp(argv[1], "ACK", 3) == 0
		    && parse_ll(argv[2], lens[2], &offset) == 0)
			replicas[r].acked = replicas[r].base + offset;

		done = (size_t) (argv[argc - 1] + lens[argc - 1] + 2 - buf);
	}
}

long long replication_next_deadline(void) {
	long long next = 0;
	for (int i = 0; i < waiter_count; i++) {
		long long d = waiters[i].deadline;
		if (d != 0 && (next == 0 || d < next)) next = d;
	}
	return next;
}

/* Answers the WAIT clients that have enough ACKs or whose timeout has passed. */
void replication_serve_waiters(long long now) {
	for (int i = waiter_count - 1; i >= 0; i--) {
		int count = count_acked(waiters[i].target);
		int expired = waiters[i].deadline != 0 && now >= waiters[i].deadline;
		if (count >= waiters[i].needed || expired) {
			reply_count(waiters[i].fd, count);
			waiters[i] = waiters[--waiter_count];
		}
	}
}

/* Opens a TCP connection to master_host:master_port. Returns the socket, or -1 on failure. */
static int connect_to_master(void) {
	struct addrinfo hints;
	memset(&hints, 0, sizeof(hints));
	hints.ai_family = AF_UNSPEC;          // "localhost" can resolve to both ::1 and 127.0.0.1
	hints.ai_socktype = SOCK_STREAM;

	char port_str[16];
	snprintf(port_str, sizeof(port_str), "%d", master_port);

	struct addrinfo *addrs;
	int rc = getaddrinfo(master_host, port_str, &hints, &addrs);
	if (rc != 0) {
		printf("Could not resolve master %s: %s\n", master_host, gai_strerror(rc));
		return -1;
	}

	// try each address until one accepts the connection
	int fd = -1;
	for (struct addrinfo *a = addrs; a != NULL; a = a->ai_next) {
		fd = socket(a->ai_family, a->ai_socktype, a->ai_protocol);
		if (fd == -1) continue;
		if (connect(fd, a->ai_addr, a->ai_addrlen) == 0) break;
		close(fd);
		fd = -1;
	}
	freeaddrinfo(addrs);

	if (fd == -1)
		printf("Could not connect to master %s:%d: %s\n", master_host, master_port, strerror(errno));
	return fd;
}



/* Reads one "\r\n" line from the master, a byte at a time so nothing after it is consumed. */
static int read_line(int fd, char *line, int size) {
	int len = 0;
	while (len < size - 1) {
		if (recv(fd, line + len, 1, 0) <= 0) return -1;
		if (line[len++] == '\n') {
			line[len] = '\0';
			return 0;
		}
	}
	return -1;
}

/* Reads "+FULLRESYNC ..." and the RDB file ("$<len>\r\n" + len bytes). The master is empty, so the file is discarded. */
static int receive_snapshot(int fd) {
	char line[128];
	if (read_line(fd, line, sizeof(line)) != 0 || strncmp(line, "+FULLRESYNC ", 12) != 0) return -1;
	if (read_line(fd, line, sizeof(line)) != 0 || line[0] != '$') return -1;

	long left = strtol(line + 1, NULL, 10);
	while (left > 0) {
		char chunk[512];
		ssize_t n = recv(fd, chunk, left < (long) sizeof(chunk) ? (size_t) left : sizeof(chunk), 0);
		if (n <= 0) return -1;
		left -= n;
	}
	return 0;
}

// bytes received from the master that are not processed yet (+1 for a terminating NUL)
static char master_buf[1024 + 1];
static size_t master_len = 0;

// replica side: bytes of commands from the master processed so far (the snapshot doesn't count)
static long long replica_offset = 0;

int replication_read_from_master(void) {
	ssize_t got = recv(master_link_fd, master_buf + master_len, sizeof(master_buf) - 1 - master_len, 0);
	if (got <= 0) return -1;
	master_len += (size_t) got;
	master_buf[master_len] = '\0';

	// run every complete command in the buffer
	size_t done = 0;
	while (done < master_len) {
		char *argv[MAX_ARGS];
		int lens[MAX_ARGS];
		int argc = parse_resp(master_buf + done, master_len - done, argv, lens, MAX_ARGS);
		if (argc < 0) break;   // the rest of this command has not arrived yet

		// where the next command starts (worked out before running, which may change argv)
		size_t next = (size_t) (argv[argc - 1] + lens[argc - 1] + 2 - master_buf);

		int is_getack = argc == 3
		                && lens[0] == 8 && strncasecmp(argv[0], "REPLCONF", 8) == 0
		                && lens[1] == 6 && strncasecmp(argv[1], "GETACK", 6) == 0;

		if (is_getack) {
			// the only command a replica answers; the offset does not include this GETACK yet
			char num[24];
			int num_len = snprintf(num, sizeof(num), "%lld", replica_offset);
			char ack[96];
			int ack_len = snprintf(ack, sizeof(ack), "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$%d\r\n%s\r\n",
			                       num_len, num);
			if (send(master_link_fd, ack, ack_len, MSG_NOSIGNAL) != ack_len)
				return -1;
		} else {
			struct outbuf out;
			buf_init(&out);
			execute_command(master_link_fd, argv, lens, argc, &out, 0);
			buf_free(&out);        // the reply is thrown away: a replica stays silent
		}
		replica_offset += (long long) (next - done);   // count every command, after processing it
		done = next;
	}

	// keep the unfinished command for the next read
	master_len -= done;
	memmove(master_buf, master_buf + done, master_len);
	return master_len < sizeof(master_buf) - 1 ? 0 : -1;   // -1: command too big for the buffer
}

int replication_start(int port) {
    int fd = connect_to_master();
    if (fd == -1)
        return -1;

    struct timeval timeout = {
        .tv_sec = 5,
        .tv_usec = 0
    };

    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO,
                   &timeout, sizeof(timeout)) == -1 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO,
                   &timeout, sizeof(timeout)) == -1) {
        perror("setsockopt");
        close(fd);
        return -1;
    }

    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", port);

    char replconf_port[128];
    int port_len = snprintf(
        replconf_port, sizeof(replconf_port),
        "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$%zu\r\n%s\r\n",
        strlen(port_str), port_str
    );

    if (port_len < 0 || (size_t)port_len >= sizeof(replconf_port)) {
        close(fd);
        return -1;
    }

    const char *commands[] = {
        "*1\r\n$4\r\nPING\r\n",
        replconf_port,
        "*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"
    };

    const char *expected[] = {
        "+PONG\r\n",
        "+OK\r\n",
        "+OK\r\n"
    };

    size_t lengths[] = {
        strlen(commands[0]),
        (size_t)port_len,
        strlen(commands[2])
    };

    const char *steps[] = {
        "PING",
        "REPLCONF listening-port",
        "REPLCONF capa"
    };

    // Send PING and both REPLCONF commands, waiting for each response.
    for (int i = 0; i < 3; i++) {
        size_t sent = 0;

        while (sent < lengths[i]) {
            ssize_t n = send(fd, commands[i] + sent,
                             lengths[i] - sent, MSG_NOSIGNAL);

            if (n <= 0) {
                perror("send");
                close(fd);
                return -1;
            }

            sent += (size_t)n;
        }

        char response[128];
        size_t received = 0;

        while (received < sizeof(response) - 1) {
            ssize_t n = recv(fd, response + received, 1, 0);

            if (n <= 0) {
                perror("recv");
                close(fd);
                return -1;
            }

            if (response[received++] == '\n')
                break;
        }

        response[received] = '\0';

        if (strcmp(response, expected[i]) != 0) {
            fprintf(stderr, "%s: unexpected response: %s\n",
                    steps[i], response);
            close(fd);
            return -1;
        }
    }

    // Step 3: Send PSYNC ? -1.
    const char *psync =
        "*3\r\n"
        "$5\r\nPSYNC\r\n"
        "$1\r\n?\r\n"
        "$2\r\n-1\r\n";

    size_t psync_len = strlen(psync);
    size_t sent = 0;

    while (sent < psync_len) {
        ssize_t n = send(fd, psync + sent,
                         psync_len - sent, MSG_NOSIGNAL);

        if (n <= 0) {
            perror("send PSYNC");
            close(fd);
            return -1;
        }

        sent += (size_t)n;
    }

    if (receive_snapshot(fd) != 0) {
        fprintf(stderr, "PSYNC: did not receive the snapshot\n");
        close(fd);
        return -1;
    }

    master_link_fd = fd;

    printf("Connected to master %s:%d, sent PSYNC\n",
           master_host, master_port);

    return 0;
}