#pragma once 

#include <stddef.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <time.h>

/*
 * NUM_CORES 		- one reactor thread per physical core. 
 *                        Each gets its own listening socket (SO_REUSEPORT),
 *                        its own epoll fd, and its own accept q in the kernel
 *
 * CONNS_PER_CORE 	- how many simultaneous conn_t's one reactor owns.
 * 			  200 * 8 cores = 1.6M sys-wide ceiling.
 * 			  At 128 bytes per conn_t: 200k * 128 = ~25MB per core.
 * 			  Fits comfortably in DRAM; L3 holds hot subset.
 *
 * MAX_CONNECTIONS 	- total sys-wide ceiling, purely derived.
*/
#include <cstdint>
#define NUM_CORES 		8 
#define CONNS_PER_CORE 		200000
#define MAX_CONNECTIONS 	(NUM_cores * CONNS_PER_CORE)

/*
 * TCP_BACKLOG		- per-listener SYN backlog for kernel queue before accept().
 *                        Linux clamps to /proc/sys/net/core/somaxconn. In prod; somaxconn
 *                        must be raised
 *
 * ACCEPT_BATCH 	- no. of max conns drained per accept loop iteration before 
 * 			  returning to epoll. accept() looped until EAGAIN. We use 
 * 			  edge-triggered (EPOLLLET) so queue must be fully drained 
 * 			  without starving; that is, reactor must not spend all its 
 * 			  cycles on accepting new connections
*/
#define TCP_BACKLOG 		4096
#define ACCEPT_BATCH 		128 

/*
 * MAX_FD 		- upper bound on fd values. Used to set size of prealloc'd 
 * 			  flat FD -> conn_t table *, giving o(1) ptr lookup for any FD.
*/
#define MAX_FD 			(1 << 20) /* 1,048,576 */

/*
 * Connection State 	- 
*/
typedef enum __attribute__((packed)) {
	CONN_ACTIVE = 0,
	CONN_DRAINING = 1,		/* write buf flushing, reads paused */
	CONN_CLOSING = 2,
} conn_state_t;
_Static_assert(sizeof(conn_state_t) == 1, "conn_state_t must be 1 byte (attr packed)");

/*
 * Per-conn state 	- metadata for a single TCP connection, owned & managed exclusively 
 * 			  by one reactor. accept_all() only touches cache line 0 per conn,
 * 			  meaning zero cache line sharing between accept() & future 
 * 			  read/write paths
*/
typedef struct {
	/* cache line 0: accept path */
	int32_t 	fd;			/* socket desc. for this conn */
	int8_t 		reactor_id;		/* which reactor thread owns it */
	conn_state_t 	state;			/* conn lifecycle */

	uint8_t 	_pad0[2];

	uint64_t 	accepted_ns;		/* timestamp for conn was accepted */
	uint64_t 	last_active_ns;		/* last I/O activity timestamp */
	
	uint8_t 	_pad1[40];

	/* cache line 1: read/write path - reserved for now  */
	uint8_t 	_reserved[64];

} __attribute__((aligned(64))) conn_t;

_Static_assert(sizeof(conn_t) 			== 128, "conn_t must be 2 cache lines");
_Static_assert(offsetof(conn_t, fd) 		== 0, "fd must be at byte 0");
_Static_assert(offsetof(conn_t, reactor_id)	== 4, "reactor_id must be at byte 4");
_Static_assert(offsetof(conn_t, state)		== 5, "state must be at byte 5");
_Static_assert(offsetof(conn_t, accepted_ns) 	== 8, "accepted_ns must be at byte 8");
_Static_assert(offsetof(conn_t, _reserved) 	== 64, "cache line 1 must be at byte 64");

/*
 * Server Config 	- accept layer configuration. Populated once at startup & passed 
 * 			  as const ptr to reactors. Never mutated after init. No locks
*/
typedef struct {
	uint16_t 	port;			/* TCP port server listens on */
	int 		num_reactors;		/* no. reactor threads (NUM_CORES) */
	int 		tcp_backlog;		/* per-listener kernel SYN backlog (TCP_BACKLOG) */
	int 		accept_batch;		/* max conns processed per accept() loop (ACCEPT_BATCH) */

	/*
	 * 1 -> accepts v6 only (IPV6_ONLY)
	 * 0 -> accepts both
	*/
	bool 		dual_stack;			

	bool 		pin_threads;		/* affinity */
	bool 		tcp_no_delay;		/* set TCP_NODELAY on sockets */
} server_config_t;

/* Global Utilities */
static inline uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static inline uint64_t now_ns_coarse(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static inline void cpu_relax(void) {
    __asm__ volatile("pause" ::: "memory");
}
