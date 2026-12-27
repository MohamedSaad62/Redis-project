#ifndef SERVER_CONFIG_H
#define SERVER_CONFIG_H

extern int is_replica;
extern char master_host[256];
extern int master_port;

extern char master_replid[41];
extern long long master_repl_offset;

extern const char *config_dir;
extern const char *config_dbfilename;

#endif