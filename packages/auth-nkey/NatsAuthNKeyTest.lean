/-
  The package's checks: the Ed25519 signer, its base64url spelling, the NKey
  encoder and the three credentials, run from one executable.

  This root is both the `NatsAuthNKeyTest` library's root and the check
  executable's root, so every check module is elaborated and the executable's
  `main` starts from the same imports.
-/
import NatsAuthNKeyTest.Harness
import NatsAuthNKeyTest.Signer
import NatsAuthNKeyTest.Credentials

open NatsAuthNKeyTest

def main : IO UInt32 := do
  let signer ← NatsAuthNKeyTest.Signer.run
  let credentials ← NatsAuthNKeyTest.Credentials.run
  let ok ← summarize (signer ++ credentials)
  return if ok then 0 else 1
