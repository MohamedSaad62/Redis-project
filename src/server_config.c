#include "server_config.h"

int is_replica = 0;
char master_host[256] = "";
int master_port = 0;

char master_replid[41] = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
long long master_repl_offset = 0;

// where the RDB file lives: set by --dir and --dbfilename
const char *config_dir = ".";
const char *config_dbfilename = "dump.rdb";