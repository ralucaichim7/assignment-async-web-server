// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <sys/types.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/sendfile.h>
#include <sys/eventfd.h>
#include <libaio.h>
#include <errno.h>

#include "aws.h"
#include "utils/util.h"
#include "utils/debug.h"
#include "utils/sock_util.h"
#include "utils/w_epoll.h"

/* server socket file descriptor */
static int listenfd;

/* epoll file descriptor */
static int epollfd;

static io_context_t ctx;
#define MAX 64
static int aws_on_path_cb(struct http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = p->data;

	memcpy(conn->request_path, buf, len);
	conn->request_path[len] = '\0';
	conn->have_path = 1;

	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the reply header. */
	const char *head_temp = "HTTP/1.1 200 OK\r\n"
							"Server: AWS-SO\r\n"
							"Content-Length: %zu\r\n"
							"Connection: close\r\n"
							"\r\n";
	conn->send_len = (size_t)snprintf(conn->send_buffer, BUFSIZ,
										head_temp, conn->file_size);
	conn->send_pos = 0;
	conn->state = STATE_SENDING_HEADER;
}

static void connection_prepare_send_404(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the 404 header. */
	const char *m = "HTTP/1.1 404 Not Found\r\n"
					"Server: AWS-SO\r\n"
					"Content-Length: 0\r\n"
					"Connection: close\r\n"
					"\r\n";
	memcpy(conn->send_buffer, m, strlen(m));
	conn->send_len = strlen(m);
	conn->send_pos = 0;
	conn->state = STATE_SENDING_404;
}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	/* TODO: Get resource type depending on request path/filename. Filename should
	 * point to the static or dynamic folder.
	 */
	const char *path = conn->request_path;

	if (strncmp(path, "/static/", 8) == 0)
		return RESOURCE_TYPE_STATIC;

	if (strncmp(path, "/dynamic/", 9) == 0)
		return RESOURCE_TYPE_DYNAMIC;
	return RESOURCE_TYPE_NONE;
}


struct connection *connection_create(int sockfd)
{
	/* TODO: Initialize connection structure on given socket. */
	struct connection *c = calloc(1, sizeof(*c));

	DIE(!c, "calloc connection");

	c->sockfd = sockfd;
	c->fd = -1;

	c->eventfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
	DIE(c->eventfd < 0, "eventfd");

	http_parser_init(&c->request_parser, HTTP_REQUEST);
	c->request_parser.data = c;

	c->state = STATE_INITIAL;
	return c;
}

void connection_start_async_io(struct connection *conn)
{
	/* TODO: Start asynchronous operation (read from file).
	 * Use io_submit(2) & friends for reading data asynchronously.
	 */
	int r;

	conn->state = STATE_ASYNC_ONGOING;
	io_prep_pread(&conn->iocb, conn->fd, conn->recv_buffer, BUFSIZ, conn->file_pos);
	conn->iocb.data = conn;

	conn->piocb[0] = &conn->iocb;
	r = io_submit(ctx, 1, conn->piocb);

	if (r < 0)
		conn->state = STATE_CONNECTION_CLOSED;
}

void connection_remove(struct connection *conn)
{
	/* TODO: Remove connection handler. */
	if (conn->fd >= 0)
		close(conn->fd);

	if (conn->eventfd >= 0)
		close(conn->eventfd);

	w_epoll_remove_fd(epollfd, conn->sockfd);
	close(conn->sockfd);
	free(conn);
}

void handle_new_connection(void)
{
	while (1) {
		struct sockaddr_in aux;

		socklen_t len = sizeof(aux);

		int r = accept(listenfd, (struct sockaddr *)&aux, &len);

		if (r < 0) {
			if (errno == EAGAIN || errno == EWOULDBLOCK)
				return;
			ERR("accept");
			return;
		}

		int f = fcntl(r, F_GETFL, 0);

		if (f >= 0)
			fcntl(r, F_SETFL, f | O_NONBLOCK);

		struct connection *c = connection_create(r);

		w_epoll_add_ptr_in(epollfd, r, c);

		c->state = STATE_RECEIVING_DATA;
	}
}

void receive_data(struct connection *conn)
{
	/* TODO: Receive message on socket.
	 * Store message in recv_buffer in struct connection.
	 */
	ssize_t b = recv(conn->sockfd, conn->recv_buffer + conn->recv_len,
						BUFSIZ - conn->recv_len, 0);

	if (b < 0) {
		if (errno != EAGAIN && errno != EWOULDBLOCK)
			conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	if (b == 0) {
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}
	conn->recv_len += (size_t)b;

	if (conn->recv_len < 4)
		return;

	for (size_t i = 0; i + 3 < conn->recv_len; i++) {
		if (!memcmp(conn->recv_buffer + i, "\r\n\r\n", 4)) {
			parse_header(conn);
			return;
		}
	}
}

int connection_open_file(struct connection *conn)
{
	/* TODO: Open file and update connection fields. */
	char p[BUFSIZ];
	struct stat s;

	if (strstr(conn->request_path, ".."))
		return -1;

	snprintf(p, BUFSIZ, "%s%s", AWS_DOCUMENT_ROOT, conn->request_path + 1);
	conn->fd = open(p, O_RDONLY);
	if (conn->fd < 0)
		return -1;

	if (fstat(conn->fd, &s) < 0) {
		close(conn->fd);
		conn->fd = -1;
		return -1;
	}

	conn->file_size = (size_t)s.st_size;
	conn->file_pos = 0;
	return 0;
}

void connection_complete_async_io(struct connection *conn)
{
	/* TODO: Complete asynchronous operation; operation returns successfully.
	 * Prepare socket for sending.
	 */
	struct io_event event;
	struct timespec tm = {0, 0};

	int get = io_getevents(ctx, 0, 1, &event, &tm);

	if (get <= 0)
		return;

	if (event.data != conn)
		return;

	if ((ssize_t)event.res < 0) {
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	conn->async_read_len = (size_t)event.res;

	if (conn->async_read_len == 0) {
		conn->state = STATE_DATA_SENT;
		return;
	}

	memcpy(conn->send_buffer, conn->recv_buffer, conn->async_read_len);
	conn->send_len = conn->async_read_len;
	conn->send_pos = 0;
	conn->file_pos += conn->async_read_len;

	conn->state = STATE_SENDING_DATA;
	w_epoll_update_ptr_inout(epollfd, conn->sockfd, conn);
}

int parse_header(struct connection *conn)
{
	/* TODO: Parse the HTTP header and extract the file path. */
	/* Use mostly null settings except for on_path callback. */
	http_parser_settings settings_on_path = {
		.on_message_begin = 0,
		.on_header_field = 0,
		.on_header_value = 0,
		.on_path = aws_on_path_cb,
		.on_url = 0,
		.on_fragment = 0,
		.on_query_string = 0,
		.on_body = 0,
		.on_headers_complete = 0,
		.on_message_complete = 0
	};

	settings_on_path.on_path = aws_on_path_cb;
	http_parser_execute(&conn->request_parser, &settings_on_path, conn->recv_buffer, conn->recv_len);

	if (!conn->have_path)
		return 0;

	conn->res_type = connection_get_resource_type(conn);

	if (conn->res_type == RESOURCE_TYPE_NONE || strstr(conn->request_path, "..")) {
		connection_prepare_send_404(conn);
		w_epoll_update_ptr_inout(epollfd, conn->sockfd, conn);
		return 0;
	}

	if (connection_open_file(conn) < 0)
		connection_prepare_send_404(conn);
	else
		connection_prepare_send_reply_header(conn);

	w_epoll_update_ptr_inout(epollfd, conn->sockfd, conn);
	return 0;
}

enum connection_state connection_send_static(struct connection *conn)
{
	/* TODO: Send static data using sendfile(2). */
	off_t off = (off_t)conn->file_pos;
	size_t l = conn->file_size - conn->file_pos;

	ssize_t m = sendfile(conn->sockfd, conn->fd, &off, l);

	if (m < 0) {
		if (errno == EAGAIN || errno == EWOULDBLOCK)
			return STATE_SENDING_DATA;
		return STATE_CONNECTION_CLOSED;
	}

	conn->file_pos = (size_t)off;

	if (conn->file_pos >= conn->file_size)
		return STATE_DATA_SENT;

	return STATE_SENDING_DATA;
}

int connection_send_data(struct connection *conn)
{
	/* May be used as a helper function. */
	/* TODO: Send as much data as possible from the connection send buffer.
	 * Returns the number of bytes sent or -1 if an error occurred
	 */
	size_t l = conn->send_len - conn->send_pos;

	if (l == 0)
		return 1;

	ssize_t m = send(conn->sockfd, conn->send_buffer + conn->send_pos, l, 0);

	if (m < 0) {
		if (errno == EAGAIN || errno == EWOULDBLOCK)
			return 0;
		return -1;
	}

	conn->send_pos += (size_t)m;
	if (conn->send_pos == conn->send_len)
		return 1;

	return 0;
}

int connection_send_dynamic(struct connection *conn)
{
	/* TODO: Read data asynchronously.
	 * Returns 0 on success and -1 on error.
	 */
	int f = connection_send_data(conn);

	if (f < 0) {
		conn->state = STATE_CONNECTION_CLOSED;
		return -1;
	}

	if (f == 1) {
		if (conn->file_pos >= conn->file_size)
			conn->state = STATE_DATA_SENT;
		else
			connection_start_async_io(conn);
	}

	return 0;
}

void handle_input(struct connection *conn)
{
	/* TODO: Handle input information: may be a new message or notification of
	 * completion of an asynchronous I/O operation.
	 */

	switch (conn->state) {
	case STATE_RECEIVING_DATA:
		receive_data(conn);
		break;
	default:
		break;
	}
}

void handle_output(struct connection *conn)
{
	/* TODO: Handle output information: may be a new valid requests or notification of
	 * completion of an asynchronous I/O operation or invalid requests.
	 */
	int c;

	switch (conn->state) {
	case STATE_SENDING_HEADER:
		c = connection_send_data(conn);
		if (c < 0) {
			conn->state = STATE_CONNECTION_CLOSED;
			break;
		}

		if (c == 1) {
			if (conn->res_type == RESOURCE_TYPE_STATIC) {
				conn->state = STATE_SENDING_DATA;
			} else if (conn->res_type == RESOURCE_TYPE_DYNAMIC) {
				connection_start_async_io(conn);
				w_epoll_update_ptr_in(epollfd, conn->sockfd, conn);
			} else {
				conn->state = STATE_DATA_SENT;
			}
		}
		break;

	case STATE_SENDING_404:
		c = connection_send_data(conn);
		if (c == 1 || c < 0)
			conn->state = STATE_404_SENT;
		break;

	case STATE_SENDING_DATA:
		if (conn->res_type == RESOURCE_TYPE_STATIC)
			conn->state = connection_send_static(conn);
		else if (conn->res_type == RESOURCE_TYPE_DYNAMIC)
			(void)connection_send_dynamic(conn);
		break;

	default:
		break;
	}
}

void handle_client(uint32_t event, struct connection *conn)
{
	/* TODO: Handle new client. There can be input and output connections.
	 * Take care of what happened at the end of a connection.
	 */
	if (event & EPOLLIN)
		handle_input(conn);

	if (event & EPOLLOUT)
		handle_output(conn);

	if (conn->state == STATE_DATA_SENT || conn->state == STATE_404_SENT ||
	    conn->state == STATE_CONNECTION_CLOSED)
		connection_remove(conn);
}

int main(void)
{
	int rc;

	/* TODO: Initialize asynchronous operations. */
	rc = io_setup(MAX, &ctx);
	DIE(rc < 0, "io_setup");

	/* TODO: Initialize multiplexing. */
	epollfd = w_epoll_create();
	DIE(epollfd < 0, "w_epoll_create");

	/* TODO: Create server socket. */
	listenfd = tcp_create_listener(AWS_LISTEN_PORT, DEFAULT_LISTEN_BACKLOG);
	DIE(listenfd < 0, "tcp_create_listener");

	/* TODO: Add server socket to epoll object*/
	int flags = fcntl(listenfd, F_GETFL, 0);

	if (flags >= 0)
		fcntl(listenfd, F_SETFL, flags | O_NONBLOCK);

	/* Uncomment the following line for debugging. */
	rc = w_epoll_add_fd_in(epollfd, listenfd);
	DIE(rc < 0, "w_epoll_add_fd_in");
	//dlog(LOG_INFO, "Server waiting for connections on port %d\n", AWS_LISTEN_PORT);

	/* server main loop */
	while (1) {
		struct epoll_event rev;

		/* TODO: Wait for events. */
		rc = epoll_wait(epollfd, &rev, 1, -1);
		if (rc < 0) {
			if (errno == EINTR)
				continue;
			continue;
		}

		/* TODO: Switch event types; consider
		 *   - new connection requests (on server socket)
		 *   - socket communication (on connection sockets)
		 */
		if (rev.data.fd == listenfd)
			handle_new_connection();
		else
			handle_client(rev.events, (struct connection *)rev.data.ptr);

		{
			struct io_event events[MAX];
			struct timespec ts = {0, 0};

			int n = io_getevents(ctx, 0, MAX, events, &ts);

			for (int i = 0; i < n; i++) {
				struct connection *c = (struct connection *)events[i].data;

				connection_complete_async_io(c);
			}
		}
	}

	return 0;
}
