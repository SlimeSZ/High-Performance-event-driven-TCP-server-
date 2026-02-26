#pragma once 

/*
 * reactor.h			- per-core reactor 
 *
 * One reactor per-core, each completely independent with its own:
 * 	- listening socket (SO_REUSEPORT)
 * 	- epoll fd
 * 	- flat fd -> conn_t* lookup 
 * 	- pre-alloc'd conn_t pool 
 * 	- accept metrics
 *
 * Threading model:
 * 	- N reactor threads created from main thread (all memory alloc'd up front)
 * 	- Each N'th reactor ran on its respective thread 
*/

#include "../common.h"
#include <cstdint>
#include <pthread.h>
#include <sys/epoll.h>
#include <stddef.h>

/*
 * Epoll batch size		- max events kernel may return per epoll_wait() call. 
 * 				  Reduces sys-call overhead, 1024 is sufficient to not 
 * 				  starve
*/
#define EPOLL_BATCH_SIZE 	1024

/*
 * Per-reactor accept metrics 	- written only by owning reactor thread, hence no _Atomic 
 * 				  counters (also reduces atomic cycle overhead, negligible
 * 				  but worth noting).
*/
typedef struct {
	uint64_t 	accepts_total;
	uint64_t 	accepts_eagain;
	uint64_t 	accepts_error;
	uint64_t 	pool_exhausted;
	uint64_t 	epoll_wakeups;
	uint64_t 	epoll_timeouts;
	uint8_t 	_pad[16];
} __attribute__((aligned(64))) reactor_metrics_t;

_Static_assert(sizeof(reactor_metrics_t) == 64, "metrics must be aligned to 1 cache line");

/*
 * Per-reactor conn pool 	- pre-allocated conn slab. No malloc or free. 
 * 				  Each reactor exclusively owns it's conn pool
 *
 * 	* flat array of conn_t slots of size CONNS_PER_CORE entries
 * 		(128-byte conn_t * CONNS_PER_CORE = ~25MB per reactor)
 * 	* 1:1 free-stack of ptrs for each conn_t slot  
 * 		(CONNS_PER_CORE * 8-byte = ~1.6MB per reactor)
*/
typedef struct {
	conn_t 		*slots;
	conn_t 		**free_stack;
	uint32_t 	top;	
	uint32_t 	capacity;
} conn_pool_t;

/*
 * Full state for a 
 * Reactor thread		- 
 *
*/
typedef struct {
	/* Cache line 0 */
	int 		   id;			     /* reactor idx [0, NUM_CORES) */	
	int 		   epfd;		     /* this reactors epoll fd */
	int 		   listen_fd;		     /* SO_REUSEPORT listener fd */	
	
	uint8_t 	   _pad0[52]; 
	
	conn_t 		   **fd_table;		     /* fd -> conn_t* lookup O(1) */
	conn_pool_t 	   *pool;		     /* pre-alloc'd conn pool */
	server_config_t    const *config;	     /* read only server config */
	
	uint8_t 	   _pad1[40];

	pthread_t 	   thread;		     /* reactor thread */

	uint8_t            _pad2[56];

	reactor_metrics_t  metrics; 		     /* metrics for this reactor */

	struct epoll_event events[EPOLL_BATCH_SIZE]; /* kernel returned events array */
} __attribute__((aligned(64))) reactor_t;

_Static_assert(offsetof(reactor_t, fd_table) == 64, "fd_table must be in cache line 1");
_Static_assert(offsetof(reactor_t, thread) == 128,  "thread must be in cache line 2");
_Static_assert(offsetof(reactor_t, metrics) == 192, "metrics must be in cache line 3");



/*
 * Fully initialize a reactor 
*/
int reactor_init(reactor_t *r, int id, const server_config_t *config);

/* Pthread entry routine for running a reactor 
 * (cast arg to reactor_t*)
*/
void *reactor_run(void *arg);

void reactor_accept_all(reactor_t *r);

int conn_pool_init(conn_pool_t *pool, uint32_t capacity);

void conn_pool_destroy(conn_pool_t *pool);

/*
 * Pop a conn_t from free stack
*/
conn_t *conn_pool_acquire(conn_pool_t *pool);

/*
 * Push back a conn_t to free stack
*/
void conn_pool_release(conn_pool_t *pool, conn_t *conn);

void conn_init(conn_t *conn, int fd, int8_t reactor_id);

void reactor_snapshot_metrics(const reactor_t *r, reactor_metrics_t *dst);

