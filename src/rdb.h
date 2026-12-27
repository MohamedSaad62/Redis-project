#ifndef RDB_H
#define RDB_H

/* Loads the string keys of the RDB file <dir>/<filename> into the store. A missing file means an empty database. */
void rdb_load(const char *dir, const char *filename);

#endif