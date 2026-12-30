/-
  The test suite's modules.

  This root exists so the checks belong to a library facet: an executable's
  root module is not part of one, so without a `NatsTest` library nothing
  elaborates `NatsTest.Harness` and the check modules, and linking the test
  executable fails on their missing object files.
-/
import NatsTest.Harness
import NatsTest.Info
import NatsTest.Wire
import NatsTest.Auth
import NatsTest.Connection
import NatsTest.Cluster
import NatsTest.Client
import NatsTest.Recovery
import NatsTest.JwtHandshake
import NatsTest.Sys
