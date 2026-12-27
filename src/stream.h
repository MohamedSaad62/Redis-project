#ifndef STREAM_H
#define STREAM_H

/* Return codes of stream_xadd (besides 0 for success). */
#define XADD_ERR_NOMEM      (-1)   // out of memory
#define XADD_ERR_NOT_GREATER (-2)  // id is equal or smaller than the stream's last id
#define XADD_ERR_ZERO_ID    (-3)   // id is 0-0
#define XADD_ERR_BAD_ID     (-4)   // id isn't a valid "<ms>-<seq>"

/* One stream entry. Entries are kept in the order they were added, which is also ID order. */
struct stream_entry {
	char *id;               // e.g. "1526919030474-0"
	int id_len;
	unsigned long long ms;  // the id as numbers: <ms>-<seq>
	unsigned long long seq;
	char **fields;          // name1, value1, name2, value2, ... (not NUL-terminated)
	int *field_lens;
	int n_fields;           // number of strings in fields (2 per pair)
};

/*
 * Appends an entry with the given id and n_fields field/value strings
 * (fields[0] = name1, fields[1] = value1, fields[2] = name2, ...) to the stream at key,
 * creating the stream first if it doesn't exist.
 *
 * The id can be explicit ("<ms>-<seq>"), "*" to have the whole id generated (the current Unix time
 * in milliseconds, with the sequence rules below), or "<ms>-*" to have only the sequence number generated:
 *   - same <ms> as the stream's last entry -> last sequence number + 1
 *   - otherwise                            -> 0 (or 1 when <ms> is 0)
 * The final id must be greater than 0-0 and strictly greater than the id of the last entry.
 *
 * On success, the id that was actually stored is written to id_out (id_out_size bytes, at least
 * 64 recommended; not NUL-terminated) and its length to *id_out_len, and 0 is returned.
 * Otherwise one of the XADD_ERR_* codes is returned and nothing is stored.
 */
int stream_xadd(const char *key, int key_len, const char *id, int id_len,
                char *fields[], int field_lens[], int n_fields,
                char *id_out, int id_out_size, int *id_out_len);

/*
 * Finds the entries whose id is between start and end (both inclusive).
 * A bound is "<ms>-<seq>", or just "<ms>" (seq defaults to 0 for start and to the maximum for end).
 * "-" means the smallest possible id and "+" the largest.
 *
 * On success returns 0 and sets *first / *count to the matching entries (they are consecutive in
 * memory; *count is 0 if the stream doesn't exist or nothing matches). The entries belong to the
 * stream: read them right away, they are invalidated by the next XADD. Returns -1 if a bound
 * is not a valid id.
 */
int stream_range(const char *key, int key_len, const char *start, int start_len,
                 const char *end, int end_len, const struct stream_entry **first, int *count);

/*
 * Finds the entries whose id is strictly greater than id ("<ms>-<seq>", or just "<ms>" meaning
 * "<ms>-0"). On success returns 0 and sets *first / *count to those entries (consecutive in memory;
 * *count is 0 if the stream doesn't exist or has nothing newer). Same lifetime rules as stream_range.
 * Returns -1 if id is not a valid id.
 */
int stream_after(const char *key, int key_len, const char *id, int id_len,
                 const struct stream_entry **first, int *count);

/*
 * Writes the id of the stream's last entry as "<ms>-<seq>" into out (NUL-terminated, out_size bytes,
 * 48 is plenty) and returns its length. "0-0" if the stream doesn't exist or is empty.
 * This is what XREAD's "$" stands for.
 */
int stream_last_id(const char *key, int key_len, char *out, int out_size);

/* Returns 1 if a stream with at least one entry exists at key, 0 otherwise. */
int stream_exists(const char *key, int key_len);

#endif