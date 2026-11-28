/*
  The OpenSSL Ed25519 bridge for the NKey signer.

  Two raw operations, each taking and returning Lean values: a 32-byte seed is
  turned into the 32-byte Ed25519 public key, or used to sign a message with the
  raw 64-byte signature returned.  The seed length is checked here as well as in
  Lean, so a caller reaching the bridge directly cannot make OpenSSL read past a
  shorter seed.

  Base64url and the NKey base32/CRC spelling stay in Lean: this file only moves
  raw bytes.  The functions return `none` (the nullary `Option` constructor) on
  a wrong seed size or any OpenSSL failure, and every EVP object is freed on
  every path, success or failure.
*/

#include <lean/lean.h>
#include <openssl/evp.h>
#include <string.h>

#define LEAN_NATS_AUTH_NKEY_SEED_BYTES 32
#define LEAN_NATS_AUTH_NKEY_PUBLIC_BYTES 32
#define LEAN_NATS_AUTH_NKEY_SIGNATURE_BYTES 64

/* A private key for a 32-byte seed, or NULL for a wrong size or OpenSSL
   failure. */
static EVP_PKEY *nkey_private_key(b_lean_obj_arg seed) {
  if (lean_sarray_size(seed) != LEAN_NATS_AUTH_NKEY_SEED_BYTES) {
    return NULL;
  }
  return EVP_PKEY_new_raw_private_key(
      EVP_PKEY_ED25519, NULL,
      (const unsigned char *)lean_sarray_cptr(seed),
      LEAN_NATS_AUTH_NKEY_SEED_BYTES);
}

/* An owned `Option.some (ByteArray bytes)`.  The caller keeps ownership of the
   returned value; the source bytes are copied. */
static lean_obj_res nkey_some_bytes(const unsigned char *bytes, size_t size) {
  lean_object *array = lean_alloc_sarray(1, size, size);
  memcpy(lean_sarray_cptr(array), bytes, size);
  lean_object *some = lean_alloc_ctor(1, 1, 0);
  lean_ctor_set(some, 0, array);
  return some;
}

/* The raw 64-byte Ed25519 signature of `message` under `seed`, or none. */
LEAN_EXPORT lean_obj_res lean_nats_auth_nkey_sign_raw(
    b_lean_obj_arg seed, b_lean_obj_arg message) {
  EVP_PKEY *key = nkey_private_key(seed);
  if (key == NULL) {
    return lean_box(0);
  }
  EVP_MD_CTX *ctx = EVP_MD_CTX_new();
  if (ctx == NULL) {
    EVP_PKEY_free(key);
    return lean_box(0);
  }
  unsigned char signature[LEAN_NATS_AUTH_NKEY_SIGNATURE_BYTES];
  size_t signature_size = sizeof(signature);
  int ok = EVP_DigestSignInit(ctx, NULL, NULL, NULL, key);
  if (ok == 1) {
    ok = EVP_DigestSign(
        ctx, signature, &signature_size,
        (const unsigned char *)lean_sarray_cptr(message),
        lean_sarray_size(message));
  }
  EVP_MD_CTX_free(ctx);
  EVP_PKEY_free(key);
  if (ok != 1 || signature_size != sizeof(signature)) {
    return lean_box(0);
  }
  return nkey_some_bytes(signature, sizeof(signature));
}

/* The raw 32-byte Ed25519 public key for `seed`, or none. */
LEAN_EXPORT lean_obj_res lean_nats_auth_nkey_public_raw(
    b_lean_obj_arg seed) {
  EVP_PKEY *key = nkey_private_key(seed);
  if (key == NULL) {
    return lean_box(0);
  }
  unsigned char public_key[LEAN_NATS_AUTH_NKEY_PUBLIC_BYTES];
  size_t public_size = sizeof(public_key);
  int ok = EVP_PKEY_get_raw_public_key(key, public_key, &public_size);
  EVP_PKEY_free(key);
  if (ok != 1 || public_size != sizeof(public_key)) {
    return lean_box(0);
  }
  return nkey_some_bytes(public_key, sizeof(public_key));
}
