import Lake
open System Lake DSL

/-!
  The `transport-leanin` package.

  The package builds against the LeanIn concurrency runtime, pinned to the
  revision this Lake dependency and the flake's source-only input both name.
  Nothing here provides a NATS carrier yet: the package's one executable is a
  loopback TCP smoke whose subject is `LeanIn.Net.Tcp` driven from a LeanIn
  executor and scheduler.

  LeanIn builds its transitive `netuv` and `leanintls` extern libraries itself.
  Lake 4.35 links a dependency's transitive extern archives into a downstream
  executable, so the only link arguments named here are the system libraries
  those archives wrap.  LeanIn's own package-relative `-L .lake/build/lib`
  arguments are deliberately not copied: they name a directory under LeanIn's
  build, not this package's.
-/

package «transport-leanin» where
  version := v!"0.1.0"
  license := "Apache-2.0"
  licenseFiles := #["../../LICENSE"]

/-! The core is a path dependency, elaborated from this checkout; LeanIn is a git
pin, fetched once into this package's own `.lake/packages` directory outside
Nix. -/
require nats from "../.."

require leanin from git "https://github.com/scidonia/leanin" @ "a8e1252cf297a254e2ef1d2d36e361c163ecb7d6"

/-! ## The loopback smoke

The smoke's root module imports its loopback peer, and an executable's root
module is compiled on its own: the modules it imports must be provided by a
library.  Both smoke modules are therefore one library target, which is what
compiles `NatsTransportLeanInTest.SmokePeer` and puts its olean on the search
path the executable is elaborated against.  The globs name the module tree
rather than the library's default single root module: this package has no
`NatsTransportLeanInTest.lean` beside the directory, and a root module is built
from its source whether or not that file exists.  The library has no native
target or link setting of its own.

`-luv` is the libuv that `netuv` wraps, and `-lssl -lcrypto` is the OpenSSL that
`leanintls` wraps; their headers and libraries come from the flake's development
and check environments, and are named by the executable that links the LeanIn
archives. -/

@[default_target]
lean_lib NatsTransportLeanInTest where
  globs := #[.submodules `NatsTransportLeanInTest]

@[default_target]
lean_exe «nats-transport-leanin-smoke» where
  root := `NatsTransportLeanInTest.Smoke
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
