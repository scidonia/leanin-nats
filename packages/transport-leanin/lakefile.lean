import Lake
open System Lake DSL

/-!
  The `leanin-nats-transport` package.

  The package builds against the LeanIn concurrency runtime, pinned to the
  revision this Lake dependency names.
  The `NatsTransportLeanIn` library carries bytes over `nats://`, `tls://`,
  `ws://` and `wss://`; the package's default executable is a loopback TCP
  smoke whose subject is `LeanIn.Net.Tcp` driven from a LeanIn executor and
  scheduler, and the channel contract driver is a non-default target.

  LeanIn builds its transitive `netuv` extern library itself. LeanIn v0.22.1
  declares no `sc_tls` dependency of its own, so this package requires the
  shared `sc_tls` v0.7.0 TLS session directly.
  Lake 4.35 links a dependency's transitive extern archives into a downstream
  executable, so the only link arguments named here are the system libraries
  those archives wrap.  LeanIn's own package-relative `-L .lake/build/lib`
  arguments are deliberately not copied: they name a directory under LeanIn's
  build, not this package's.
-/

package «leanin-nats-transport» where
  version := v!"0.2.0"
  license := "Apache-2.0"
  licenseFiles := #["../../LICENSE"]

/-! The core is a path dependency, elaborated from this checkout; LeanIn is a git
pin, fetched once into this package's own `.lake/packages` directory outside
Nix. -/
require «leanin-nats» from "../.."

require leanin from git "https://github.com/scidonia/leanin" @ "cc6a4c3987580e1473dd51e3fe70974e92933d1b"

/-! `http` is the shared `sc-http-lean` package. The WebSocket routes render and
validate their Upgrade with `Http.WebSocket.Handshake`, parse the response head
with `Http.Wire`, and carry frames and messages with `Http.WebSocket.Frame` and
`Http.WebSocket.Message`. It is a pure library: this package still supplies the
LeanIn TCP and TLS carriers. -/
require http from git "https://github.com/scidonia/sc-http-lean.git" @ "84b2c855746914d58543e95ca89f1c6f6847e543"

/-! `sc_tls` is the shared verified TLS session the LeanIn carrier's TLS paths
use. LeanIn v0.22.1 declares no `sc_tls` dependency of its own, so this package
requires it directly. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git" @ "v0.7.0"

/-! ## The transport library

`NatsTransportLeanIn` is a default library.  Its modules live under
`NatsTransport/`, and its root module `NatsTransportLeanIn.lean` is the umbrella
that imports the library's public modules.  The root module belongs to the
library's module set because a precompiled consumer loads a library's shared
library as a plugin and calls its library initializer, which exists only when
the library has a root module; the globs therefore name both the root module
and the `NatsTransport` subtree.  A module added under the tree is compiled by
the library without a further manifest edit.  The library has no native target
or link setting of its own. -/

@[default_target]
lean_lib NatsTransportLeanIn where
  globs := #[.one `NatsTransportLeanIn, .submodules `NatsTransport]
  /- LeanIn's module files carry `@[extern]` opaques whose native
  implementations live in LeanIn's `netuv` and `pinned_cell` extern archives,
  which a plain olean build cannot resolve: precompiling the modules builds and
  loads their native archive so a LeanIn import elaborates. -/
  precompileModules := true

/-! ## The loopback smoke

The smoke's root module imports its loopback peer, and an executable's root
module is compiled on its own: the modules it imports must be provided by a
library.  The modules the executable roots import are therefore one library
target, which is what compiles `NatsTransportLeanInTest.SmokePeer` and puts its
olean on the search path the executable is elaborated against.  The library
root module `NatsTransportLeanInTest.lean` is the umbrella that imports those
modules: a precompiled consumer outside the library, such as a driver root,
loads the library's shared library as a plugin and calls its library
initializer, which exists only when the library has a root module.  The globs
name the root module and the library's ten modules one by one — `ChannelPeers`,
`ClientPeers`,
`JetStreamPeers`, `MachineHandler`, `ServicePeers`, `ContractJetStream`,
`ContractReconnectReplay`, `ContractReconnectPolicies`, `Smoke` and
`SmokePeer` — so the default build compiles those,
`ContractJetStream` included, and not the four non-default driver roots
`ContractChannel`, `ContractClient`, `ContractService` and
`ContractJetStreamRuntime`, each of which its own executable declares.
`ContractJetStream` is a library module rather than a root because the
`ContractJetStreamRuntime` driver root imports it.  The library has no native
target or link setting of its own.

`-luv` is the libuv that `netuv` wraps, and `-lssl -lcrypto` is the OpenSSL that
the shared `sc_tls` session bridge wraps; their headers and libraries come from the flake's development
and check environments, and are named by the executable that links the LeanIn
archives. -/

@[default_target]
lean_lib NatsTransportLeanInTest where
  globs := #[.one `NatsTransportLeanInTest,
             .one `NatsTransportLeanInTest.ChannelPeers,
             .one `NatsTransportLeanInTest.ClientPeers,
             .one `NatsTransportLeanInTest.JetStreamPeers,
             .one `NatsTransportLeanInTest.MachineHandler,
             .one `NatsTransportLeanInTest.ServicePeers,
             .one `NatsTransportLeanInTest.DispatchPeers,
             .one `NatsTransportLeanInTest.ContractJetStream,
             .one `NatsTransportLeanInTest.ContractReconnectReplay,
             .one `NatsTransportLeanInTest.ContractReconnectPolicies,
             .one `NatsTransportLeanInTest.Smoke,
             .one `NatsTransportLeanInTest.SmokePeer]
  /- The peers import the same LeanIn surface as the library above, so the
  same precompilation archive is needed for their `@[extern]` opaques. -/
  precompileModules := true

@[default_target]
lean_exe «nats-transport-leanin-smoke» where
  root := `NatsTransportLeanInTest.Smoke
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-! ## The channel contract driver

The channel driver is non-default: a plain `lake build` builds the libraries
and the smoke and does not require this driver's root module to exist.  It is
built and run by target name once its root module is present, and it carries
the same system libraries the smoke names. -/

lean_exe «nats-transport-leanin-contract-channel» where
  root := `NatsTransportLeanInTest.ContractChannel
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-! ## The client contract driver

Like the channel driver, the client driver is non-default: it is built and run
by target name once its root module is present, and it carries the same system
libraries. -/

lean_exe «nats-transport-leanin-contract-client» where
  root := `NatsTransportLeanInTest.ContractClient
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-! ## The JetStream contract driver

Like the other contract drivers, the JetStream driver is non-default: it is
built and run by target name once its root module is present, and it carries
the same system libraries. -/

lean_exe «nats-transport-leanin-contract-jetstream» where
  root := `NatsTransportLeanInTest.ContractJetStreamRuntime
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-! ## The service contract driver

The service driver is non-default like the other contract drivers: it is built
and run by target name once its root module is present, and it carries the same
system libraries. -/

lean_exe «nats-transport-leanin-contract-service» where
  root := `NatsTransportLeanInTest.ContractService
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-! ## The dispatch contract driver

The dispatch driver is non-default like the other contract drivers: it is built
and run by target name once its root module is present, and it carries the same
system libraries. -/

lean_exe «nats-transport-leanin-contract-dispatch» where
  root := `NatsTransportLeanInTest.ContractDispatch
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
