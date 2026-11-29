/-
  The test suite's entry point: every check prints its own line, and the
  process exits non-zero when any of them failed.  `lake build` compiles this
  executable without running it; the non-zero exit is what makes `nats-test`
  and `nix flake check` — which runs the suite — fail rather than report a
  green build.
-/
import NatsTest.Harness
import NatsTest.Info
import NatsTest.Wire
import NatsTest.Auth
import NatsTest.Connection
import NatsTest.Client
import NatsTest.JwtHandshake

open NatsTest

def main : IO UInt32 := do
  let wire ← NatsTest.Wire.run
  let info ← NatsTest.Info.run
  let auth ← NatsTest.Auth.run
  let connection ← NatsTest.Connection.run
  let client ← NatsTest.Client.run
  let jwtHandshake ← NatsTest.JwtHandshake.run
  let ok ← summarize (wire ++ info ++ auth ++ connection ++ client ++ jwtHandshake)
  if ok then
    return 0
  else
    return 1
