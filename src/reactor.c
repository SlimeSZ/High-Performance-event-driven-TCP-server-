#include "reactor.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <stdint.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/epoll.h>

/*
 * 1) SOCK_STREAM good in create_listen_fd?
*/

static int epoll_fd(void) {
	int fd = epoll_create1(EPOLL_CLOEXEC);
	if (fd < 0) { perror("epoll_create1"); return -1; }
	return fd;
}

static int create_listen_fd(const server_config_t *config) {
	int fd = socket(
		AF_INET6, 
		SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC | SOCK_STREAM,
		0
	);
	if (fd < 0) { perror("socket"); return -1; }

	/* rebind to port instantly on crash */
	int opt = 1;
	if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
		perror("setsockopt SO_REUSEADDR");
		goto fail;
	}

	/* let multiple sockets bind to one port simultaneously */
	if (setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) < 0) {
		perror("setsockopt SO_REUSEPORT");
		goto fail;
	}

	/* configure protocol stack */
	int v6only = config->dual_stack ? 0 : 1; 
	if (setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &v6only, sizeof(v6only)) < 0) {
		perror("setsockopt IPV6_V6ONLY");
		goto fail;
	}

	if (config->tcp_no_delay) {
		if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt)) < 0) {
			perror("setsockopt TCP_NODELAY");
			goto fail;
		}
	}

	struct sockaddr_in6 addr = {
		.sin6_family = AF_INET6,
		.sin6_port = htons(config->port),
		.sin6_addr = in6addr_any,
	};

	if (bind(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
		perror("bind");
		goto fail;
	}

	if (listen(fd, config->tcp_backlog) < 0) {
		perror("listen");
		goto fail;
	}

	return fd;

fail:
	close(fd);
	return -1;

}

/*
 * r->listen_fd created in reactor_init
*/
static int register_listenfd_epoll(const reactor_t *r) {
	struct epoll_event ev = {
		/* EPOLLLET - must drain all available data/conns or lose them */
		.events = EPOLLIN | EPOLLET,
		.data.fd = r->listen_fd,
	};
	if (epoll_ctl(r->epfd, EPOLL_CTL_ADD, r->listen_fd, &ev) < 0) {
		perror("epoll_ctl EPOLL_CTL_ADD listen_fd");
		return -1;
	}

	return 0;
}

/*
 * for reactor->fd_table
*/
static conn_t **alloc_fd_table(void) {
	conn_t **table = calloc(MAX_FD, sizeof(conn_t*));
	if (!table) {
		perror("calloc fd_table");
		return NULL;
	}
	return table;
}

int conn_pool_init(conn_pool_t *pool, uint32_t capacity) {
	pool->slots = aligned_alloc(64, capacity * sizeof(conn_t));
	if (!pool->slots) {
		perror("aligned_alloc conn slots");
		return -1;
	}
	memset(pool->slots, 0, capacity * sizeof(conn_t));

	pool->free_stack = malloc(capacity * sizeof(conn_t*));
	if (!pool->free_stack) {
		perror("malloc free_stack");
		free(pool->slots);
		pool->slots = NULL;
		return -1;
	}

	for (uint32_t i = 0; i < capacity; i++) 
		pool->free_stack[i] = &pool->slots[i];

	pool->top = capacity;
	pool->capacity = capacity;

	return 0;
}

conn_t *conn_pool_acquire(conn_pool_t *pool) {
	if (pool->top == 0) return NULL;
	return pool->free_stack[--pool->top];
}

void conn_pool_release(conn_pool_t *pool, conn_t *conn) {
	pool->free_stack[pool->top++] = conn;
}

void conn_init(conn_t *conn, int fd, int8_t reactor_id) {
	memset(conn, 0, sizeof(conn_t));
	
	conn->fd = fd;
	conn->reactor_id = reactor_id;
	uint64_t now = now_ns_coarse();
	conn->state = CONN_ACTIVE;
	conn->accepted_ns = now;
	conn->last_active_ns = now;
}

void reactor_destroy(reactor_t *r) {
	if (!r) return;

	if (r->pool->free_stack) {
		free(r->pool->free_stack);
		r->pool->free_stack = NULL;
	}

	if (r->pool->slots) {
		free(r->pool->slots);
		r->pool->slots = NULL;
	}

	r->pool->top = 0; 
	r->pool->capacity = 0;

	if (r->pool) {
		conn_pool_destroy(r->pool);
		free(r->pool);
		r->pool = NULL;
	}

	if (r->fd_table) {
		free(r->fd_table);
		r->fd_table = NULL;
	}

	if (r->listen_fd >= 0) {
		close(r->listen_fd);
		r->listen_fd = -1;
	}

	if (r->epfd >= 0) {
		close(r->epfd);
		r->epfd = -1;
	}
}

int reactor_init(reactor_t *r, int id, const server_config_t *config) {
	memset(r, 0, sizeof(reactor_t));

	r->id = id;
	r->config = config;
	r->epfd = -1;
	r->listen_fd = -1;

	/* epoll fd */
	r->epfd = epoll_fd();
	if (r->listen_fd < 0) goto fail;

	/* listening socket */
	r->listen_fd = create_listen_fd(config);
	if (r->listen_fd < 0) goto fail;

	/* register listen fd in epoll */
	if (register_listenfd_epoll(r) < 0) goto fail;

	/* fd lookup table */
	r->fd_table = alloc_fd_table();
	if (!r->fd_table) goto fail;

	/* connection pool */
	r->pool = calloc(1, sizeof(conn_pool_t));
	if (!r->pool) {
		perror("calloc conn_pool_t");
		goto fail;
	}

	if (conn_pool_init(r->pool, CONNS_PER_CORE) < 0) 
		goto fail;

	return 0;

fail:
	reactor_destroy(r);
	return -1;
}

void reactor_accept_all(reactor_t *r) {
	int accepted = 0;

	/* accept incoming connections by draining kernel accept queue */
	while (accepted < r->config->accept_batch) {
		struct sockaddr_in6 peer_addr;
		socklen_t peer_len = sizeof(peer_addr);

		int fd = accept4(r->listen_fd,
			(struct sockaddr*)&peer_addr,
			&peer_len,
			SOCK_NONBLOCK | SOCK_CLOEXEC
		);

		/* Kernel accept queue is empty - return (done) */
		if (fd < 0) {
			/* 
			 * EAGAIN/EWOULDBLOCK ensures we drain the accept queue, as we 
			 * must otherwise we lose all incoming connections (EPOLLET)
			 */
			if (errno == EAGAIN || errno == EWOULDBLOCK) 
				r->metrics.accepts_eagain++;
			else {
				perror("accept");
				r->metrics.accepts_error++;
			}
			return;
		}
		accepted++;

		if (fd >= MAX_FD) {
			close(fd);
			r->metrics.accepts_error++;
			continue;
		}

		/* init + configure connection state */
		conn_t *conn = conn_pool_acquire(r->pool);
		if (!conn) {
			close(fd);
			r->metrics.pool_exhausted++;
			continue;
		}
		conn_init(conn, fd, (int8_t)r->id);

		/* register fd for later read/writes in reactors fd table w. O(1) lookup */
		r->fd_table[fd] = conn;

		/* register fd in epoll for later read/writes */
		struct epoll_event ev = {
			.events = EPOLLIN | EPOLLET | EPOLLRDHUP,
			.data.ptr = conn, // .ptr stores conn directly
		};
		if (epoll_ctl(r->epfd, EPOLL_CTL_ADD, fd, &ev) < 0) {
			perror("epoll_ctl EPOLL_CTL_ADD conn");
			r->fd_table[fd] = NULL;
			conn_pool_release(r->pool, conn);
			close(fd);
			r->metrics.accepts_error++;
			continue;
		}

		r->metrics.accepts_total++;
	}
}

void *reactor_run(void *arg) {
	reactor_t *r = (reactor_t*)arg;

	fprintf(stderr, "reactor %d: running on core %d, listen_fd=%d, epfd=%d\n",
		r->id, r->id, r->listen_fd, r->epfd);

	while (1) {
		int nfds = epoll_wait(r->epfd, r->events, EPOLL_BATCH_SIZE, -1);

		if (nfds < 0) {
			if (errno == EINTR)
				continue;
			perror("epoll_wait");
			break;
		}

		if (nfds == 0) {
			r->metrics.epoll_timeouts++;
			continue;
		}

		r->metrics.epoll_wakeups++;

		for (int i = 0; i < nfds; i++) {
			struct epoll_event *ev = &r->events[i];

			/*
			 * New connection(s) - reactor accept all
			*/
			if (ev->data.fd == r->listen_fd) {
				reactor_accept_all(r);
				continue;
			}

			/*
			 * Connection fd event - IMPLEMENT CLIENT INCOMING DATA PROCESS 
			 * 			 FN
			*/
			conn_t *conn = (conn_t*)ev->data.ptr;
			(void)conn;	 // placeholder for now
		}
	}
	
}











