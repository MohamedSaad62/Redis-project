#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <netinet/ip.h>
#include <string.h>
#include <strings.h>   // strncasecmp (case-insensitive compare, commands can be "echo" or "ECHO")
#include <errno.h>
#include <unistd.h>

#include "resp.h"
#include "store.h"
#include "blocked.h"
#include "buffer.h"
#include "commands.h"
#include "transaction.h"
#include "server_config.h"
#include "replication.h"
#include "rdb.h"

int clients[100];
int client_count = 0;

int main(int main_argc, char *main_argv[]) {
	setbuf(stdout, NULL);
	setbuf(stderr, NULL);

	printf("Logs from your program will appear here!\n");

	// the port to listen on: 6379 unless the program was started with --port <number>
	int port = 6379;
	for (int i = 1; i < main_argc; i++) {
		if (strcmp(main_argv[i], "--port") == 0 && i + 1 < main_argc) {
			char *endp;
			long p = strtol(main_argv[i + 1], &endp, 10);
			if (*main_argv[i + 1] == '\0' || *endp != '\0' || p < 1 || p > 65535) {
				printf("Invalid port: %s\n", main_argv[i + 1]);
				return 1;
			}
			port = (int) p;
			i++;   // skip the number we just consumed
		}
		else if (strcmp(main_argv[i], "--dir") == 0 && i + 1 < main_argc) {
			config_dir = main_argv[++i];          // program arguments stay valid, no copy needed
		}
		else if (strcmp(main_argv[i], "--dbfilename") == 0 && i + 1 < main_argc) {
			config_dbfilename = main_argv[++i];
		}
		else if (strcmp(main_argv[i], "--replicaof") == 0 && i + 1 < main_argc) {
			// --replicaof "<host> <port>": the host and port come as one argument, separated by a space
			char host[256];
			int mport;
			if (sscanf(main_argv[i + 1], "%255s %d", host, &mport) != 2 || mport < 1 || mport > 65535) {
				printf("Invalid --replicaof value: %s (expected \"<host> <port>\")\n", main_argv[i + 1]);
				return 1;
			}
			strcpy(master_host, host);   // fits: at most 255 characters were read
			master_port = mport;
			is_replica = 1;
			i++;   // skip the value we just consumed
		}
	}

	rdb_load(config_dir, config_dbfilename);   // before any client can connect

	int server_fd;
	server_fd = socket(AF_INET, SOCK_STREAM, 0);
	if (server_fd == -1) {
		printf("Socket creation failed: %s...\n", strerror(errno));
		return 1;
	}

	int reuse = 1;
	if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
		printf("SO_REUSEADDR failed: %s \n", strerror(errno));
		return 1;
	}

	struct sockaddr_in serv_addr = { .sin_family = AF_INET,
	                                 .sin_port = htons(port),
	                                 .sin_addr = { htonl(INADDR_ANY) },
	                               };
	if (bind(server_fd, (struct sockaddr *) &serv_addr, sizeof(serv_addr)) != 0) {
		printf("Bind failed: %s \n", strerror(errno));
		return 1;
	}

	int connection_backlog = 5;
	if (listen(server_fd, connection_backlog) != 0) {
		printf("Listen failed: %s \n", strerror(errno));
		return 1;
	}

	// a replica starts the handshake with its master now that it is listening itself
	if (is_replica) replication_start(port);

	fd_set master_fds;
	FD_ZERO(&master_fds);
	FD_SET(server_fd, &master_fds);
	int max_fd = server_fd;

	// a replica also waits for commands from its master
	if (master_link_fd != -1) {
		FD_SET(master_link_fd, &master_fds);
		if (master_link_fd > max_fd) max_fd = master_link_fd;
	}

	printf("Listening on port %d\n", port);
	if (is_replica) printf("Replica of %s:%d\n", master_host, master_port);
	printf("Waiting for a client to connect...\n");
	while (1) {
		fd_set read_fds = master_fds;
		// sleep until a socket is ready, or until the nearest BLPOP deadline (NULL = no deadline)
		struct timeval tv;
		struct timeval *tvp = NULL;
		long long next_deadline = blocked_next_deadline();
		long long wait_deadline = replication_next_deadline();   // the nearest WAIT timeout
		if (wait_deadline != 0 && (next_deadline == 0 || wait_deadline < next_deadline))
			next_deadline = wait_deadline;
		if (next_deadline != 0) {
			long long wait = next_deadline - now_ms();
			if (wait < 0) wait = 0;
			tv.tv_sec = wait / 1000;
			tv.tv_usec = (wait % 1000) * 1000;
			tvp = &tv;
		}

		int ready = select(max_fd + 1, &read_fds, NULL, NULL, tvp);
		if (ready == -1)
			continue;

		blocked_expire(now_ms());   // reply "*-1\r\n" to BLPOP clients whose timeout passed

		if (FD_ISSET(server_fd, &read_fds)) {
			int client_fd = accept(server_fd, NULL, NULL);
			if (client_fd == -1) {
				printf("Accept failed: %s \n", strerror(errno));
				close(server_fd);
				return 1;
			}
			clients[client_count++] = client_fd;
			FD_SET(client_fd, &master_fds);
			if (client_fd > max_fd) max_fd = client_fd;
		}

		if (master_link_fd != -1 && FD_ISSET(master_link_fd, &read_fds)) {
			if (replication_read_from_master() != 0) {
				printf("Lost the connection to the master\n");
				FD_CLR(master_link_fd, &master_fds);
				close(master_link_fd);
				master_link_fd = -1;
			}
		}

		char buffer[1024];
		for (int i = 0; i < client_count; i++) {
			int fd = clients[i];
			if (!FD_ISSET(fd, &read_fds)) continue;

			ssize_t n = recv(fd, buffer, sizeof(buffer), 0);

			// n <= 0 means the client disconnected (or error): clean up
			if (n <= 0) {
				blocked_remove_fd(fd);   // forget it if it was blocked on BLPOP / XREAD
				txn_reset(fd);           // and forget any open MULTI
				replication_remove_replica(fd);   // stop propagating if this was the replica
				close(fd);
				FD_CLR(fd, &master_fds);
				clients[i] = clients[--client_count];
				i--;   // re-check this slot, it now holds a different client
				continue;
			}

			// a replica only sends ACKs, and never gets a reply
			if (replication_is_replica(fd)) {
				replication_read_acks(fd, buffer, n);
				continue;
			}

			// ---------------- parse the command, run it, send the reply ----------------
			char *argv[MAX_ARGS];
			int lens[MAX_ARGS];
			int argc = parse_resp(buffer, n, argv, lens, MAX_ARGS);

			struct outbuf out;      // the reply is collected here and sent in one go
			buf_init(&out);

			int is_exec_name = argc >= 1 && lens[0] == 4 && strncasecmp(argv[0], "EXEC", 4) == 0;
			int is_discard_name = argc >= 1 && lens[0] == 7 && strncasecmp(argv[0], "DISCARD", 7) == 0;
			int is_watch_name = argc >= 1 && lens[0] == 5 && strncasecmp(argv[0], "WATCH", 5) == 0;

			if (argc == 1 && lens[0] == 5 && strncasecmp(argv[0], "MULTI", 5) == 0) {
				// MULTI -> "+OK\r\n", and remember that this client is now in a transaction
				if (txn_begin(fd) != 0)
					buf_append_str(&out, "-ERR MULTI calls can not be nested\r\n");
				else
					buf_append_str(&out, "+OK\r\n");

			} else if (txn_active(fd) && is_watch_name) {
				// WATCH has to come before MULTI: it is refused, not queued, and the transaction stays open
				buf_append_str(&out, "-ERR WATCH inside MULTI is not allowed\r\n");

			} else if (txn_active(fd) && argc >= 1 && !is_exec_name && !is_discard_name) {
				// inside a transaction every command (except EXEC / DISCARD) is queued instead of run
				if (txn_queue(fd, buffer, n) == 0)
					buf_append_str(&out, "+QUEUED\r\n");
				else
					buf_append_str(&out, "-ERR out of memory\r\n");

			} else if (argc == 1 && is_exec_name) {
				if (!txn_active(fd))
					buf_append_str(&out, "-ERR EXEC without MULTI\r\n");
				else
					txn_exec(fd, &out);      // run the queued commands, reply with the array of their replies

			} else if (argc == 1 && is_discard_name) {
				if (!txn_active(fd)) {
					buf_append_str(&out, "-ERR DISCARD without MULTI\r\n");
				} else {
					txn_reset(fd);           // throw away the queued commands and end the transaction
					buf_append_str(&out, "+OK\r\n");
				}

			} else {
				execute_command(fd, argv, lens, argc, &out, 1);
			}

			if (out.failed) {
				const char *oom = "-ERR out of memory\r\n";
				send(fd, oom, strlen(oom), MSG_NOSIGNAL);
			} else if (out.len > 0) {
				send(fd, out.data, out.len, MSG_NOSIGNAL);   // nothing to send if the client was just blocked
			}
			buf_free(&out);
		}

		// after reading any new ACKs: answer the WAIT clients that are done
		replication_serve_waiters(now_ms());
	}

	close(server_fd);
	return 0;
}