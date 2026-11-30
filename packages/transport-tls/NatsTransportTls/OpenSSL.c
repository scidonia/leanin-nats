/*
  The OpenSSL TLS bridge shared by every transport.

  A TLS connection here is driven entirely from Lean: the socket belongs to
  Lean's asynchronous IO, and this file never touches it.  Instead each
  connection holds a pair of memory BIOs.  Lean hands received ciphertext to
  `feed`, asks for the next plaintext chunk with `read`, and sends whatever
  `take_output` reports as the session's outbound ciphertext.  Every one of
  those calls is non-blocking, so holding a lock across them cannot stall the
  other direction of the connection.

  Verification is not optional and has no switch.  `new` loads the system's
  default trust paths, adds the locations named by `SSL_CERT_FILE` and
  `SSL_CERT_DIR` when the environment sets them, and adds the caller's
  certificate-authority file on top when one is given.  If the system paths
  cannot be loaded, a supplied file is used on its own as the trust anchor;
  with no such file, setup fails before the handshake.  It requires a peer
  certificate, requires TLS 1.2 or later, and pins the configured host as the
  verification name (an IP literal is compared as an address, a name is also
  sent as SNI).  A verified handshake is
  therefore the only way for `handshake` to report success, and a failure names
  which check refused: the trust chain, the name, or the handshake itself.

  End of stream is the peer's to prove, never the transport's: `input_eof`
  reports that the socket has ended, and `read` accepts an end only when the
  peer's close_notify arrived (recorded as a received shutdown).  A transport
  that stops mid-connection is refused as a truncated stream instead of being
  reported as a clean end, so a cut connection cannot look like an orderly
  close.

  Every OpenSSL object is freed on every path: `free` releases the session,
  its context and the remembered host, and it is the only place that does.
*/

#include <lean/lean.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <arpa/inet.h>
#include <stdlib.h>
#include <string.h>

/* Longest diagnostic this file builds; OpenSSL's own error strings are much
   shorter and the host name is bounded by the URI that produced it. */
#define NATS_TRANSPORT_TLS_MESSAGE_BYTES 640

/* Largest buffer handed to one `SSL_read`/`SSL_write` call, because both take
   an `int` length and the caller's buffer may be the whole frame. */
#define NATS_TRANSPORT_TLS_IO_BYTES (1024 * 1024)

/* One TLS connection: the client context, its single session, and the host
   name the session is verified against. */
typedef struct {
  SSL_CTX *ctx;
  SSL *ssl;
  char *host;
} nats_transport_tls;

/*! ## Lean value construction */

/* `Except.error message` */
static lean_obj_res tls_except_error(const char *message) {
  lean_object *result = lean_alloc_ctor(0, 1, 0);
  lean_ctor_set(result, 0, lean_mk_string(message));
  return result;
}

/* `Except.ok value`, taking ownership of `value`. */
static lean_obj_res tls_except_ok(lean_object *value) {
  lean_object *result = lean_alloc_ctor(1, 1, 0);
  lean_ctor_set(result, 0, value);
  return result;
}

/* A `ByteArray` holding a copy of `size` bytes. */
static lean_obj_res tls_byte_array(const unsigned char *data, size_t size) {
  lean_object *array = lean_alloc_sarray(1, size, size);
  if (size > 0) {
    memcpy(lean_sarray_cptr(array), data, size);
  }
  return array;
}

/* The `ReadOutcome` constructors, in the declaration order the Lean module
   uses: data, eof, wantRead, wantWrite. */
static lean_obj_res tls_read_data(lean_object *bytes) {
  lean_object *result = lean_alloc_ctor(0, 1, 0);
  lean_ctor_set(result, 0, bytes);
  return result;
}

static lean_obj_res tls_read_eof(void) { return lean_alloc_ctor(1, 0, 0); }

static lean_obj_res tls_read_want_read(void) { return lean_alloc_ctor(2, 0, 0); }

static lean_obj_res tls_read_want_write(void) { return lean_alloc_ctor(3, 0, 0); }

/*! ## Diagnostics */

/* Append OpenSSL's most recent queued error to `message`. */
static void tls_detail(char *message, size_t size, const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    snprintf(message, size, "%s", what);
    return;
  }
  char detail[256];
  ERR_error_string_n(error, detail, sizeof detail);
  snprintf(message, size, "%s: %s", what, detail);
}

/* Why a handshake did not complete, naming the check that refused it. */
static void tls_handshake_failure(nats_transport_tls *tls, char *message, size_t size) {
  long verify = SSL_get_verify_result(tls->ssl);
  if (verify == X509_V_ERR_HOSTNAME_MISMATCH || verify == X509_V_ERR_IP_ADDRESS_MISMATCH) {
    snprintf(message, size, "the server's certificate does not match %s: %s",
             tls->host, X509_verify_cert_error_string(verify));
    return;
  }
  if (verify != X509_V_OK) {
    snprintf(message, size, "the server's certificate chain did not verify: %s",
             X509_verify_cert_error_string(verify));
    return;
  }
  tls_detail(message, size, "the TLS handshake failed");
}

/*! ## The connection */

/* Drain everything the session has queued for the peer. */
static lean_obj_res tls_take_output(SSL *ssl) {
  BIO *write_bio = SSL_get_wbio(ssl);
  size_t pending = (size_t)BIO_ctrl_pending(write_bio);
  lean_object *array = lean_alloc_sarray(1, pending, pending);
  size_t written = 0;
  while (written < pending) {
    int count = BIO_read(write_bio, lean_sarray_cptr(array) + written,
                         (int)(pending - written));
    if (count <= 0) {
      break;
    }
    written += (size_t)count;
  }
  if (written == pending) {
    return array;
  }
  /* A short read leaves the tail of the allocation uninitialised; hand back
     an exactly sized copy instead. */
  lean_object *trimmed = tls_byte_array(lean_sarray_cptr(array), written);
  lean_dec(array);
  return trimmed;
}

/* The `ByteArray` wrapped as an IO result, the shape every extern here
   returns. */
static lean_obj_res tls_io_bytes(lean_object *bytes) {
  return lean_io_result_mk_ok(bytes);
}

/* Whether `host` is an IP literal; an address is verified as an address and
   gets no SNI, which RFC 6066 forbids for bare addresses. */
static int tls_host_is_address(const char *host) {
  struct in_addr v4;
  struct in6_addr v6;
  return inet_pton(AF_INET, host, &v4) == 1 || inet_pton(AF_INET6, host, &v6) == 1;
}

/*! Open one connection.

The system trust paths are loaded first and the caller's file is added to the
same store, so a private authority extends the system roots rather than
replacing them.  If the system paths cannot be loaded, a supplied file alone
anchors verification; with no file, or a file that cannot be read, setup fails
closed.  Returns `Except.error` with a diagnostic when any part of the setup
fails, and frees everything it allocated on the way out. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_new(b_lean_obj_arg host_obj,
                                             b_lean_obj_arg ca_file_obj) {
  const char *host = lean_string_cstr(host_obj);
  const char *ca_file = NULL;
  if (lean_obj_tag(ca_file_obj) != 0) {
    ca_file = lean_string_cstr(lean_ctor_get(ca_file_obj, 0));
  }

  char message[NATS_TRANSPORT_TLS_MESSAGE_BYTES];
  ERR_clear_error();

  SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
  if (ctx == NULL) {
    tls_detail(message, sizeof message, "cannot create a TLS client context");
    return lean_io_result_mk_ok(tls_except_error(message));
  }
  if (SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION) != 1) {
    tls_detail(message, sizeof message, "cannot require TLS 1.2");
    SSL_CTX_free(ctx);
    return lean_io_result_mk_ok(tls_except_error(message));
  }
  SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, NULL);
  /* Renegotiation would make one direction need to write while the other is
     reading, which this bridge cannot carry; it is not needed by either
     supported topology. */
  SSL_CTX_set_options(ctx, SSL_OP_NO_RENEGOTIATION);
  SSL_CTX_set_mode(ctx, SSL_MODE_ENABLE_PARTIAL_WRITE |
                            SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
  /* The system roots are the default trust anchor.  A host whose system
     store cannot be loaded may still be reached through an explicit file: the
     file then stands alone as the verified anchor.  With no file, or a file
     that cannot be read, the connection fails before the handshake instead of
     proceeding unverified. */
  if (SSL_CTX_set_default_verify_paths(ctx) != 1) {
    unsigned long error = ERR_get_error();
    char defaults_detail[256];
    if (error == 0) {
      snprintf(defaults_detail, sizeof defaults_detail, "%s", "no OpenSSL detail");
    } else {
      ERR_error_string_n(error, defaults_detail, sizeof defaults_detail);
    }
    if (ca_file == NULL) {
      snprintf(message, sizeof message,
               "cannot load the system certificate authorities: %s", defaults_detail);
      SSL_CTX_free(ctx);
      return lean_io_result_mk_ok(tls_except_error(message));
    }
    if (SSL_CTX_load_verify_locations(ctx, ca_file, NULL) != 1) {
      unsigned long ca_error = ERR_get_error();
      char ca_detail[256];
      if (ca_error == 0) {
        snprintf(ca_detail, sizeof ca_detail, "%s", "no OpenSSL detail");
      } else {
        ERR_error_string_n(ca_error, ca_detail, sizeof ca_detail);
      }
      snprintf(message, sizeof message,
               "cannot load the system certificate authorities (%s) or the "
               "certificate authorities in %s: %s",
               defaults_detail, ca_file, ca_detail);
      SSL_CTX_free(ctx);
      return lean_io_result_mk_ok(tls_except_error(message));
    }
  } else if (ca_file != NULL &&
             SSL_CTX_load_verify_locations(ctx, ca_file, NULL) != 1) {
    unsigned long error = ERR_get_error();
    char detail[256];
    if (error == 0) {
      snprintf(detail, sizeof detail, "%s", "no OpenSSL detail");
    } else {
      ERR_error_string_n(error, detail, sizeof detail);
    }
    snprintf(message, sizeof message,
             "cannot load the certificate authorities in %s: %s", ca_file, detail);
    SSL_CTX_free(ctx);
    return lean_io_result_mk_ok(tls_except_error(message));
  }

  /* The locations the environment names are loaded explicitly as well.  The
     platform default-path loader consults them, but a build whose default
     lookup finds a store the environment does not reach would otherwise
     silently drop the anchors it names.  This is best effort, exactly like
     that loader: a location that cannot be read adds nothing to the store,
     and the handshake still refuses any chain the store cannot verify, so a
     missing path is not a setup failure. */
  const char *env_file = getenv("SSL_CERT_FILE");
  const char *env_dir = getenv("SSL_CERT_DIR");
  if ((env_file != NULL || env_dir != NULL) &&
      SSL_CTX_load_verify_locations(ctx, env_file, env_dir) != 1) {
    ERR_clear_error();
  }

  SSL *ssl = SSL_new(ctx);
  if (ssl == NULL) {
    tls_detail(message, sizeof message, "cannot create a TLS session");
    SSL_CTX_free(ctx);
    return lean_io_result_mk_ok(tls_except_error(message));
  }

  BIO *read_bio = BIO_new(BIO_s_mem());
  BIO *write_bio = BIO_new(BIO_s_mem());
  if (read_bio == NULL || write_bio == NULL) {
    tls_detail(message, sizeof message, "cannot create the TLS session's buffers");
    BIO_free(read_bio);
    BIO_free(write_bio);
    SSL_free(ssl);
    SSL_CTX_free(ctx);
    return lean_io_result_mk_ok(tls_except_error(message));
  }
  /* An empty memory BIO must ask for a retry, not report end-of-stream: the
     handshake's first step and every idle read begin with no input buffered,
     and end-of-stream is signalled by the socket, not by this buffer.  A
     return of 0 here would fail the handshake before any ciphertext arrived
     and would stop the pump on the first read with nothing buffered. */
  BIO_set_mem_eof_return(read_bio, -1);
  /* `SSL_set_bio` takes ownership of both buffers. */
  SSL_set_bio(ssl, read_bio, write_bio);
  SSL_set_connect_state(ssl);

  X509_VERIFY_PARAM *param = SSL_get0_param(ssl);
  X509_VERIFY_PARAM_set_hostflags(param, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
  int is_address = tls_host_is_address(host);
  if (is_address) {
    if (X509_VERIFY_PARAM_set1_ip_asc(param, host) != 1) {
      tls_detail(message, sizeof message, "cannot configure the address to verify");
      SSL_free(ssl);
      SSL_CTX_free(ctx);
      return lean_io_result_mk_ok(tls_except_error(message));
    }
  } else {
    if (X509_VERIFY_PARAM_set1_host(param, host, strlen(host)) != 1) {
      tls_detail(message, sizeof message, "cannot configure the host name to verify");
      SSL_free(ssl);
      SSL_CTX_free(ctx);
      return lean_io_result_mk_ok(tls_except_error(message));
    }
    if (SSL_set_tlsext_host_name(ssl, host) != 1) {
      tls_detail(message, sizeof message, "cannot send the host name during the handshake");
      SSL_free(ssl);
      SSL_CTX_free(ctx);
      return lean_io_result_mk_ok(tls_except_error(message));
    }
  }

  nats_transport_tls *tls = malloc(sizeof *tls);
  char *remembered = strdup(host);
  if (tls == NULL || remembered == NULL) {
    free(tls);
    free(remembered);
    SSL_free(ssl);
    SSL_CTX_free(ctx);
    return lean_io_result_mk_ok(
        tls_except_error("cannot allocate the TLS connection's state"));
  }
  tls->ctx = ctx;
  tls->ssl = ssl;
  tls->host = remembered;
  return lean_io_result_mk_ok(tls_except_ok(lean_box_usize((size_t)tls)));
}

/*! Advance the handshake.

`true` means the peer's chain and name were verified and the session is
established; `false` means more ciphertext is needed.  A refusal names the
check that refused it. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_handshake(size_t handle) {
  nats_transport_tls *tls = (nats_transport_tls *)handle;
  char message[NATS_TRANSPORT_TLS_MESSAGE_BYTES];
  ERR_clear_error();
  int result = SSL_do_handshake(tls->ssl);
  if (result == 1) {
    return lean_io_result_mk_ok(tls_except_ok(lean_box(1)));
  }
  int error = SSL_get_error(tls->ssl, result);
  if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE) {
    return lean_io_result_mk_ok(tls_except_ok(lean_box(0)));
  }
  tls_handshake_failure(tls, message, sizeof message);
  return lean_io_result_mk_ok(tls_except_error(message));
}

/*! Hand received ciphertext to the session. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_feed(size_t handle,
                                             b_lean_obj_arg bytes) {
  nats_transport_tls *tls = (nats_transport_tls *)handle;
  size_t length = lean_sarray_size(bytes);
  const unsigned char *data = lean_sarray_cptr(bytes);
  size_t offset = 0;
  while (offset < length) {
    int count = BIO_write(SSL_get_rbio(tls->ssl), data + offset,
                          (int)(length - offset));
    if (count <= 0) {
      ERR_clear_error();
      return lean_io_result_mk_ok(
          tls_except_error("cannot hand received bytes to the TLS session"));
    }
    offset += (size_t)count;
  }
  return lean_io_result_mk_ok(tls_except_ok(lean_box(0)));
}

/*! Tell the session that the transport has ended.

Called once by the reader after the socket reports end-of-stream and every
received byte has been handed to `feed`.  Setting the read BIO's end-of-stream
return to 0 makes the next `SSL_read` observe the end: it then reports the
peer's close_notify as a clean end, or refuses a stream that ended without one.
Leaving the retry sentinel (-1) in place would make an ended transport look
like an idle one forever. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_input_eof(size_t handle) {
  nats_transport_tls *tls = (nats_transport_tls *)handle;
  BIO *read_bio = SSL_get_rbio(tls->ssl);
  if (read_bio != NULL) {
    BIO_set_mem_eof_return(read_bio, 0);
  }
  return lean_io_result_mk_ok(lean_box(0));
}

/*! Ciphertext the session wants sent, in order.  Empty when there is none. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_take_output(size_t handle) {
  nats_transport_tls *tls = (nats_transport_tls *)handle;
  return tls_io_bytes(tls_take_output(tls->ssl));
}

/*! Read up to `size` plaintext bytes without blocking.

Constructors are `data`, `eof`, `wantRead`, `wantWrite`.  `wantWrite` means the
session produced ciphertext that must be sent before it can continue, which is
what `take_output` reports. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_read(size_t handle, uint32_t size) {
  nats_transport_tls *tls = (nats_transport_tls *)handle;
  if (size == 0) {
    return lean_io_result_mk_ok(tls_except_ok(tls_read_want_read()));
  }
  if (size > NATS_TRANSPORT_TLS_IO_BYTES) {
    size = NATS_TRANSPORT_TLS_IO_BYTES;
  }
  unsigned char *buffer = malloc(size);
  if (buffer == NULL) {
    return lean_io_result_mk_ok(
        tls_except_error("cannot allocate a TLS read buffer"));
  }
  char message[NATS_TRANSPORT_TLS_MESSAGE_BYTES];
  ERR_clear_error();
  int count = SSL_read(tls->ssl, buffer, (int)size);
  if (count > 0) {
    lean_object *bytes = tls_byte_array(buffer, (size_t)count);
    free(buffer);
    return lean_io_result_mk_ok(tls_except_ok(tls_read_data(bytes)));
  }
  free(buffer);
  int error = SSL_get_error(tls->ssl, count);
  if (error == SSL_ERROR_WANT_READ) {
    return lean_io_result_mk_ok(tls_except_ok(tls_read_want_read()));
  }
  if (error == SSL_ERROR_WANT_WRITE) {
    return lean_io_result_mk_ok(tls_except_ok(tls_read_want_write()));
  }
  /* An end is accepted only when the peer proved it with a close_notify,
     which OpenSSL records as a received shutdown.  Anything else that reads
     as end-of-stream is a transport that stopped mid-connection, and calling
     it normal EOF would turn a cut connection into an orderly close. */
  int received_shutdown =
      (SSL_get_shutdown(tls->ssl) & SSL_RECEIVED_SHUTDOWN) != 0;
  if (received_shutdown &&
      (error == SSL_ERROR_ZERO_RETURN || error == SSL_ERROR_SYSCALL)) {
    ERR_clear_error();
    return lean_io_result_mk_ok(tls_except_ok(tls_read_eof()));
  }
  if (error == SSL_ERROR_SYSCALL && ERR_peek_error() == 0) {
    snprintf(message, sizeof message,
             "the TLS stream ended without a close_notify (truncated)");
    ERR_clear_error();
    return lean_io_result_mk_ok(tls_except_error(message));
  }
#if defined(OPENSSL_VERSION_MAJOR) && OPENSSL_VERSION_MAJOR >= 3
  /* OpenSSL 3 reports an end without close_notify as an error of its own
     rather than as a bare system call failure. */
  if (error == SSL_ERROR_SSL &&
      ERR_GET_REASON(ERR_peek_error()) == SSL_R_UNEXPECTED_EOF_WHILE_READING) {
    snprintf(message, sizeof message,
             "the TLS stream ended without a close_notify (truncated)");
    ERR_clear_error();
    return lean_io_result_mk_ok(tls_except_error(message));
  }
#endif
  tls_detail(message, sizeof message, "the TLS record layer failed");
  ERR_clear_error();
  return lean_io_result_mk_ok(tls_except_error(message));
}

/*! Encrypt `bytes` from `offset` on.

The count of accepted bytes is returned; `0` means the session needs inbound
data before it can continue, which the caller reports rather than retries
behind the reader's back.  Ciphertext produced by the accepted bytes is drained
by `take_output`. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_write(size_t handle,
                                              b_lean_obj_arg bytes,
                                              size_t offset) {
  nats_transport_tls *tls = (nats_transport_tls *)handle;
  size_t length = lean_sarray_size(bytes);
  if (offset >= length) {
    return lean_io_result_mk_ok(tls_except_ok(lean_box_usize(0)));
  }
  size_t remaining = length - offset;
  if (remaining > NATS_TRANSPORT_TLS_IO_BYTES) {
    remaining = NATS_TRANSPORT_TLS_IO_BYTES;
  }
  char message[NATS_TRANSPORT_TLS_MESSAGE_BYTES];
  ERR_clear_error();
  int count = SSL_write(tls->ssl, lean_sarray_cptr(bytes) + offset,
                        (int)remaining);
  if (count > 0) {
    return lean_io_result_mk_ok(tls_except_ok(lean_box_usize((size_t)count)));
  }
  int error = SSL_get_error(tls->ssl, count);
  if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE) {
    return lean_io_result_mk_ok(tls_except_ok(lean_box_usize(0)));
  }
  tls_detail(message, sizeof message, "the TLS record layer failed to send");
  ERR_clear_error();
  return lean_io_result_mk_ok(tls_except_error(message));
}

/*! Start the session's shutdown and return the close_notify to send. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_shutdown(size_t handle) {
  nats_transport_tls *tls = (nats_transport_tls *)handle;
  ERR_clear_error();
  SSL_shutdown(tls->ssl);
  ERR_clear_error();
  return tls_io_bytes(tls_take_output(tls->ssl));
}

/*! Release the session, its context and the remembered host. */
LEAN_EXPORT lean_obj_res lean_nats_transport_tls_free(size_t handle) {
  nats_transport_tls *tls = (nats_transport_tls *)handle;
  if (tls == NULL) {
    return lean_io_result_mk_ok(lean_box(0));
  }
  if (tls->ssl != NULL) {
    /* Frees the two memory BIOs it owns as well. */
    SSL_free(tls->ssl);
  }
  if (tls->ctx != NULL) {
    SSL_CTX_free(tls->ctx);
  }
  free(tls->host);
  free(tls);
  return lean_io_result_mk_ok(lean_box(0));
}
