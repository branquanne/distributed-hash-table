/**
* Datakommunikation och Datornät HT26
* OU2
*
* File: hashtable.h
*
* A hashtable implementation handling collisions by chaining.
*
* The hashtable does not make copies of inserted keys or values.
* The caller is responsible for keeping the keys valid and unchanged
* while stored in the hashtable. Keys are never deallocated by the
* hashtable.
*
* The caller is also responsible for keeping values valid and unchanged
* while stored in the hashtable. If a free_function is provided, values
* will be deallocated when replaced, removed or ht_destroy is called.
*
* Author: Hanna Littorin    (c19hln@cs.umu.se)
* Author: Algot Heimereson  (dv23ahn@cs.umu.se)
* Author: Linus Svedberg    (oi22lsg@cs.umu.se)
* Version: 1.1
**/

#ifndef __HASHTABLE_H
#define __HASHTABLE_H


#include <stdbool.h>


typedef struct ht ht;
typedef struct entry entry;
typedef void (*free_function)(void*);

#define MAX_SIZE 256
#define KEY_LEN 12
#define hash_t uint8_t

/**
* Function:     ht_create()
* Description:  Initializes an empty hashtable.
* Input:        *free_function - a function aimed to free the value of the key-value set
*               or NULL if wanting to free outside of remove/destroy functions.
* Returns:      pointer to a struct ht
**/
ht* ht_create(free_function free_function);

/**
* Function:     ht_insert()
* Description:  inserts a key-value pair to the hash table. If the key already exists
*               in table, then the corresponding value of that key will be replaced
*               with the new value. NOTE - if no free_function was specified
*               at creation of the table, the old value needs to be freed outside
*               of this function.
*
* Input:        *ht - pointer to a struct ht
                *key - character pointer or uint8_t* array, 12 bytes, no null-termination.
                *value - the value to be inserted
* Returns:      pointer to the modified table
**/
ht* ht_insert(struct ht *ht, char *key, void *value);


/**
* Function:     ht_remove()
* Description:  removes the key-value set from the table. If a free_function
*               was specified at creation of the table the value will be freed.
*
* Input:        *ht - pointer to a struct ht
*               *key - character pointer or uint8_t* array, 12 bytes, no null-termination
*
* Returns:      pointer to the modified table.
**/
ht* ht_remove(struct ht *ht, char *key);


/**
* Function:     ht_lookup()
* Description:  Get value with given key from table.
* Input:        *ht - pointer to a struct ht
*               *key - character pointer or uint8_t* array, 12 bytes, no null-termination
*
* Returns:      value associated with the given key, or NULL if not found.
**/
void *ht_lookup(struct ht *ht, char *key);

/**
* Function:     ht_destroy()
* Description:  frees memory allocated with the hashtable. The keys will not be 
*               deallocated. If a free_function was provided to ht_create, the 
*               stored values will be deallocated.
* Input:        *ht - pointer to a struct ht
* Returns:      Nothing.
**/
void ht_destroy(struct ht *ht);

/**
* Function:     ht_is_empty()
* Description:  Checks if the hashtable is empty.
* Input:        *ht - pointer to a struct ht
*
* Returns:      true if the table is empty, false otherwise.
**/
bool ht_is_empty(struct ht *ht);

/**
* Function:     ht_get_num_items
* Description:  Gets the number of items in the hashtable
* Input:        *ht - pointer to a struct ht
*
* Returns:      The number of items in the hashtable.
**/
int ht_get_num_items(struct ht *ht);

#endif