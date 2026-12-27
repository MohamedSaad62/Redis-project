#ifndef LIST_H
#define LIST_H

/*
 * Appends n_elems elements (elems[i] / elem_lens[i]) to the end of the list stored at key,
 * creating the list first if it doesn't exist.
 * Returns the number of elements in the list after appending, or -1 on failure.
 */
int list_rpush(const char *key, int key_len, char *elems[], int elem_lens[], int n_elems);

/*
 * Like list_rpush, but inserts each element at the start of the list, one after the other,
 * so the elements end up in reverse order (LPUSH k a b c -> c, b, a).
 */
int list_lpush(const char *key, int key_len, char *elems[], int elem_lens[], int n_elems);

/*
 * Returns the number of elements in the list at key, or 0 if the list doesn't exist.
 */
int list_len(const char *key, int key_len);

/*
 * Returns the elements of the list at key between start and stop (both inclusive).
 * Negative indexes count from the end (-1 = last element).
 * Out-of-range indexes are clamped; a missing list or empty range gives 0.
 * On return, *items / *lens point at the first selected element (owned by the list,
 * do not free) and the return value is how many elements are selected.
 */
int list_range(const char *key, int key_len, long long start, long long stop,
               char ***items, int **lens);

/*
 * Removes the first element of the list at key.
 * Returns 0 and sets *elem (malloc'd copy, the caller must free it) and *elem_len.
 * Returns -1 if the list doesn't exist or is empty.
 */
int list_lpop(const char *key, int key_len, char **elem, int *elem_len);

/*
 * Removes up to count elements from the start of the list at key.
 * Returns how many were removed (count is capped at the list's length) and sets
 * *elems / *elem_lens to malloc'd arrays holding them: the caller must free each
 * elems[i], then elems and elem_lens.
 * Returns -1 if the list doesn't exist or is empty, -2 if out of memory.
 */
int list_lpop_n(const char *key, int key_len, long long count, char ***elems, int **elem_lens);

#endif