/-
  The NKey/JWT auth package: an Ed25519 signer behind the core's `Signer` seam,
  and the three credentials that use it.

  The core owns the protocol and the wire shapes; this package owns the
  cryptography and the NKey spelling.  It is the only place in the repository
  that reaches for OpenSSL, and its native bridge is a trusted dependency rather
  than a proof: see `NatsAuthNKey.OpenSSL.c` for the raw operations and
  `NatsAuthNKey.Signer` for the Lean validation around them.
-/
import NatsAuthNKey.Signer
import NatsAuthNKey.Credential
