/*
  A local TLS terminator for the WSS contract checks.

  This file is test-only: it is linked into the terminated contract executable
  and never into the transport library.  A handle listens on loopback for one
  client, completes a TLS handshake with it using a certificate and key the
  fixture generated, and then copies the decrypted byte stream to the broker's
  plaintext WebSocket listener and back.  It parses neither WebSocket nor NATS:
  the client and the real broker speak both protocols end to end, and this
  process only terminates TLS in between, the way an ingress or a tunnel in
  front of a `no_tls: true` NATS listener does.

  The listener and every socket are non-blocking and one worker thread drives
  one connection, so `start` returns as soon as the listener is bound and
  `stop` can end the worker without waiting on a read.  A client that is not
  speaking TLS — the plaintext upgrade a client without WSS support sends — is
  refused by closing the connection: the handshake failure is cleared and the
  worker ends, not the process.
*/

#include <lean/lean.h>
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include <openssl/err.h>
#include <openssl/ssl.h>

/* Longest diagnostic this file builds; the fixture's paths and OpenSSL's own
   error strings are shorter. */
#define PROXY_MESSAGE_BYTES 640

/* One relay buffer.  A WebSocket frame's payload is copied through unchanged,
   so the buffer bounds one read, not one message. */
#define PROXY_BUFFER_BYTES (16 * 1024)

/* How long a poll may wait before it re-checks the stop flag. */
#define PROXY_POLL_MS 200

/* One terminator: its listening socket, the pipe that wakes the worker, the
   TLS context loaded from the fixture's certificate and key, and the worker
   that serves the one client it accepts. */
typedef struct {
  int listen_fd;
  int wake_read;
  int wake_write;
  uint16_t port;
  uint16_t backend_port;
  SSL_CTX *ctx;
  pthread_t worker;
  int worker_started;
  atomic_int stop;
} tls_proxy;

/*! ## Lean value construction */

/* `Except.error message` */
static lean_obj_res proxy_except_error(const char *message) {
  lean_object *result = lean_alloc_ctor(0, 1, 0);
  lean_ctor_set(result, 0, lean_mk_string(message));
  return result;
}

/* `Except.ok value`, taking ownership of `value`. */
static lean_obj_res proxy_except_ok(lean_object *value) {
  lean_object *result = lean_alloc_ctor(1, 1, 0);
  lean_ctor_set(result, 0, value);
  return result;
}

/*! ## Diagnostics */

/* Append the most recent OpenSSL error, or the last socket error, to `what`. */
static void proxy_detail(char *message, size_t size, const char *what) {
  unsigned long error = ERR_get_error();
  if (error != 0) {
    char detail[256];
    ERR_error_string_n(error, detail, sizeof detail);
    snprintf(message, size, "%s: %s", what, detail);
    return;
  }
  snprintf(message, size, "%s: %s", what, strerror(errno));
}

/*! ## Socket helpers */

static void proxy_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags >= 0) {
    (void)fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  }
}

/* Wait for `events` on `fd`, returning 1 when ready, 0 when the handle was
   stopped, and -1 when the wait itself failed.  The wake pipe is part of every
   wait so `stop` never has to close a socket another thread is polling. */
static int proxy_wait(tls_proxy *proxy, int fd, short events) {
  for (;;) {
    struct pollfd fds[2] = {
      {fd, events, 0},
      {proxy->wake_read, POLLIN, 0},
    };
    int ready = poll(fds, 2, PROXY_POLL_MS);
    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }
    if (ready == 0) {
      if (atomic_load(&proxy->stop) != 0) {
        return 0;
      }
      continue;
    }
    if (fds[1].revents != 0) {
      return 0;
    }
    if (fds[0].revents != 0) {
      return 1;
    }
  }
}

/* Write all of `length` bytes to a non-blocking plaintext socket. */
static int proxy_socket_write(tls_proxy *proxy, int fd, const unsigned char *data,
                              size_t length) {
  size_t offset = 0;
  while (offset < length) {
    if (atomic_load(&proxy->stop) != 0) {
      return 0;
    }
    ssize_t written = write(fd, data + offset, length - offset);
    if (written > 0) {
      offset += (size_t)written;
      continue;
    }
    if (written < 0 && errno == EINTR) {
      continue;
    }
    if (written < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      if (proxy_wait(proxy, fd, POLLOUT) != 1) {
        return 0;
      }
      continue;
    }
    return 0;
  }
  return 1;
}

/* Write all of `length` bytes through the TLS session to the client. */
static int proxy_tls_write(tls_proxy *proxy, SSL *ssl, const unsigned char *data,
                           size_t length) {
  size_t offset = 0;
  while (offset < length) {
    if (atomic_load(&proxy->stop) != 0) {
      return 0;
    }
    ERR_clear_error();
    int written = SSL_write(ssl, data + offset, (int)(length - offset));
    if (written > 0) {
      offset += (size_t)written;
      continue;
    }
    int error = SSL_get_error(ssl, written);
    short events;
    if (error == SSL_ERROR_WANT_WRITE) {
      events = POLLOUT;
    } else if (error == SSL_ERROR_WANT_READ) {
      events = POLLIN;
    } else {
      ERR_clear_error();
      return 0;
    }
    if (proxy_wait(proxy, SSL_get_fd(ssl), events) != 1) {
      return 0;
    }
  }
  return 1;
}

/*! ## The worker */

/* Complete the server-side handshake.  A peer that is not speaking TLS leaves
   the handshake with an error; that is reported as a refusal, not a crash. */
static int proxy_handshake(tls_proxy *proxy, SSL *ssl) {
  for (;;) {
    if (atomic_load(&proxy->stop) != 0) {
      return 0;
    }
    ERR_clear_error();
    int result = SSL_accept(ssl);
    if (result == 1) {
      return 1;
    }
    int error = SSL_get_error(ssl, result);
    if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE) {
      short events = error == SSL_ERROR_WANT_WRITE ? POLLOUT : POLLIN;
      if (proxy_wait(proxy, SSL_get_fd(ssl), events) != 1) {
        return 0;
      }
      continue;
    }
    ERR_clear_error();
    return 0;
  }
}

/* Connect to the broker's plaintext WebSocket listener on loopback. */
static int proxy_connect_backend(uint16_t port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_port = htons(port);
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (connect(fd, (struct sockaddr *)&address, sizeof address) != 0) {
    close(fd);
    return -1;
  }
  proxy_nonblocking(fd);
  return fd;
}

/* Copy bytes in both directions until either side ends or the handle stops.

   Only this thread touches the TLS session: a concurrent reader and writer
   sharing one `SSL` is not safe, and neither the WebSocket framing nor the
   NATS command stream is bounded by a message here, so a byte relay is all
   that is needed. */
static void proxy_relay(tls_proxy *proxy, SSL *ssl, int client, int backend) {
  unsigned char buffer[PROXY_BUFFER_BYTES];
  for (;;) {
    if (atomic_load(&proxy->stop) != 0) {
      return;
    }
    ERR_clear_error();
    int decrypted = SSL_read(ssl, buffer, (int)sizeof buffer);
    if (decrypted > 0) {
      if (!proxy_socket_write(proxy, backend, buffer, (size_t)decrypted)) {
        return;
      }
      continue;
    }
    int error = SSL_get_error(ssl, decrypted);
    if (error == SSL_ERROR_ZERO_RETURN) {
      return;
    }
    if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) {
      ERR_clear_error();
      return;
    }
    short client_events = error == SSL_ERROR_WANT_WRITE ? POLLOUT : POLLIN;
    ssize_t reached = read(backend, buffer, sizeof buffer);
    if (reached > 0) {
      if (!proxy_tls_write(proxy, ssl, buffer, (size_t)reached)) {
        return;
      }
      continue;
    }
    if (reached == 0) {
      return;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno != EAGAIN && errno != EWOULDBLOCK) {
      return;
    }
    struct pollfd fds[3] = {
      {backend, POLLIN, 0},
      {client, client_events, 0},
      {proxy->wake_read, POLLIN, 0},
    };
    int ready = poll(fds, 3, PROXY_POLL_MS);
    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      return;
    }
    if (ready == 0) {
      continue;
    }
    if (fds[2].revents != 0) {
      return;
    }
  }
}

/* Serve exactly one client, then end.  Every resource this opens is closed
   here on every path, whether the handshake succeeded or the peer was not
   speaking TLS. */
static void *proxy_worker(void *argument) {
  tls_proxy *proxy = (tls_proxy *)argument;
  int client = -1;
  int backend = -1;
  SSL *ssl = NULL;

  /* Wait for the single connection, or for the stop signal. */
  for (;;) {
    if (atomic_load(&proxy->stop) != 0) {
      goto done;
    }
    struct pollfd fds[2] = {
      {proxy->listen_fd, POLLIN, 0},
      {proxy->wake_read, POLLIN, 0},
    };
    int ready = poll(fds, 2, PROXY_POLL_MS);
    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      goto done;
    }
    if (ready == 0) {
      continue;
    }
    if (fds[1].revents != 0) {
      goto done;
    }
    if ((fds[0].revents & POLLIN) != 0) {
      break;
    }
    if (fds[0].revents != 0) {
      goto done;
    }
  }

  client = accept(proxy->listen_fd, NULL, NULL);
  if (client < 0) {
    goto done;
  }
  proxy_nonblocking(client);
  ssl = SSL_new(proxy->ctx);
  if (ssl == NULL) {
    goto done;
  }
  if (SSL_set_fd(ssl, client) != 1) {
    goto done;
  }
  if (!proxy_handshake(proxy, ssl)) {
    goto done;
  }
  backend = proxy_connect_backend(proxy->backend_port);
  if (backend < 0) {
    goto done;
  }
  proxy_relay(proxy, ssl, client, backend);

done:
  if (ssl != NULL) {
    ERR_clear_error();
    (void)SSL_shutdown(ssl);
    ERR_clear_error();
    SSL_free(ssl);
  }
  if (backend >= 0) {
    close(backend);
  }
  if (client >= 0) {
    close(client);
  }
  return NULL;
}

/*! ## The entry points */

/* Start a terminator: bind loopback on an ephemeral port, load the fixture's
   certificate and key, and start the worker that serves one client.  The
   returned handle is the pointer to the terminator. */
LEAN_EXPORT lean_obj_res lean_nats_ws_contract_tls_proxy_start(
    b_lean_obj_arg certificate_obj, b_lean_obj_arg key_obj, uint16_t backend_port) {
  const char *certificate = lean_string_cstr(certificate_obj);
  const char *key = lean_string_cstr(key_obj);
  char message[PROXY_MESSAGE_BYTES];
  ERR_clear_error();

  /* A peer that closes while the relay writes raises SIGPIPE by default; this
     process reports the failure through the relay's return, not a signal. */
  (void)signal(SIGPIPE, SIG_IGN);

  tls_proxy *proxy = (tls_proxy *)calloc(1, sizeof(tls_proxy));
  if (proxy == NULL) {
    snprintf(message, sizeof message, "cannot allocate the TLS terminator");
    return lean_io_result_mk_ok(proxy_except_error(message));
  }
  proxy->listen_fd = -1;
  proxy->wake_read = -1;
  proxy->wake_write = -1;
  proxy->backend_port = backend_port;
  atomic_init(&proxy->stop, 0);

  proxy->ctx = SSL_CTX_new(TLS_server_method());
  if (proxy->ctx == NULL) {
    proxy_detail(message, sizeof message, "cannot create the terminator's TLS context");
    goto fail;
  }
  if (SSL_CTX_set_min_proto_version(proxy->ctx, TLS1_2_VERSION) != 1) {
    proxy_detail(message, sizeof message, "cannot require TLS 1.2 from the client");
    goto fail;
  }
  SSL_CTX_set_options(proxy->ctx, SSL_OP_NO_RENEGOTIATION);
  if (SSL_CTX_use_certificate_chain_file(proxy->ctx, certificate) != 1) {
    proxy_detail(message, sizeof message, "cannot load the terminator's certificate");
    goto fail;
  }
  if (SSL_CTX_use_PrivateKey_file(proxy->ctx, key, SSL_FILETYPE_PEM) != 1) {
    proxy_detail(message, sizeof message, "cannot load the terminator's private key");
    goto fail;
  }
  if (SSL_CTX_check_private_key(proxy->ctx) != 1) {
    proxy_detail(message, sizeof message,
                 "the terminator's private key does not match its certificate");
    goto fail;
  }

  proxy->listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (proxy->listen_fd < 0) {
    proxy_detail(message, sizeof message, "cannot create the terminator's socket");
    goto fail;
  }
  int reuse = 1;
  (void)setsockopt(proxy->listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_port = 0;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (bind(proxy->listen_fd, (struct sockaddr *)&address, sizeof address) != 0) {
    proxy_detail(message, sizeof message, "cannot bind the terminator to loopback");
    goto fail;
  }
  socklen_t address_size = sizeof address;
  if (getsockname(proxy->listen_fd, (struct sockaddr *)&address, &address_size) != 0) {
    proxy_detail(message, sizeof message, "cannot read the terminator's bound port");
    goto fail;
  }
  proxy->port = ntohs(address.sin_port);
  if (listen(proxy->listen_fd, 4) != 0) {
    proxy_detail(message, sizeof message, "cannot listen for the terminator's client");
    goto fail;
  }
  proxy_nonblocking(proxy->listen_fd);

  int wake[2];
  if (pipe(wake) != 0) {
    proxy_detail(message, sizeof message, "cannot create the terminator's wake pipe");
    goto fail;
  }
  proxy->wake_read = wake[0];
  proxy->wake_write = wake[1];
  proxy_nonblocking(proxy->wake_read);
  proxy_nonblocking(proxy->wake_write);

  if (pthread_create(&proxy->worker, NULL, proxy_worker, proxy) != 0) {
    snprintf(message, sizeof message, "cannot start the terminator's worker thread");
    goto fail;
  }
  proxy->worker_started = 1;

  return lean_io_result_mk_ok(proxy_except_ok(lean_box_usize((size_t)proxy)));

fail:
  if (proxy->listen_fd >= 0) {
    close(proxy->listen_fd);
  }
  if (proxy->wake_read >= 0) {
    close(proxy->wake_read);
  }
  if (proxy->wake_write >= 0) {
    close(proxy->wake_write);
  }
  if (proxy->ctx != NULL) {
    SSL_CTX_free(proxy->ctx);
  }
  free(proxy);
  return lean_io_result_mk_ok(proxy_except_error(message));
}

/* The port the handle's listener is bound to. */
LEAN_EXPORT lean_obj_res lean_nats_ws_contract_tls_proxy_port(size_t handle) {
  tls_proxy *proxy = (tls_proxy *)handle;
  return lean_io_result_mk_ok(lean_box(proxy == NULL ? 0 : (size_t)proxy->port));
}

/* Stop the worker, close every socket, and release the handle. */
LEAN_EXPORT lean_obj_res lean_nats_ws_contract_tls_proxy_stop(size_t handle) {
  tls_proxy *proxy = (tls_proxy *)handle;
  if (proxy == NULL) {
    return lean_io_result_mk_ok(lean_box(0));
  }
  atomic_store(&proxy->stop, 1);
  char byte = 's';
  ssize_t ignored = write(proxy->wake_write, &byte, 1);
  (void)ignored;
  if (proxy->worker_started) {
    pthread_join(proxy->worker, NULL);
  }
  if (proxy->listen_fd >= 0) {
    close(proxy->listen_fd);
  }
  if (proxy->wake_read >= 0) {
    close(proxy->wake_read);
  }
  if (proxy->wake_write >= 0) {
    close(proxy->wake_write);
  }
  if (proxy->ctx != NULL) {
    SSL_CTX_free(proxy->ctx);
  }
  free(proxy);
  return lean_io_result_mk_ok(lean_box(0));
}
