#ifndef COMMANDS_H
#define COMMANDS_H

#include "buffer.h"

#define MAX_ARGS 64

/*
 * Runs one parsed command (argv / lens / argc, as filled in by parse_resp) for the client on fd,
 * and appends its RESP reply to ob. It never writes to the client's socket itself, so the caller
 * decides what to do with the reply (send it, or join it with others for EXEC).
 *
 * can_block says whether commands that can wait for data (BLPOP, XREAD BLOCK) may block the client.
 * Inside a transaction it is 0 and they answer as if their timeout had already passed.
 *
 * Clients that were blocked and get served because of this command (a push or XADD) are answered
 * directly on their own sockets.
 */
void execute_command(int fd, char *argv[], int lens[], int argc, struct outbuf *ob, int can_block);

#endif