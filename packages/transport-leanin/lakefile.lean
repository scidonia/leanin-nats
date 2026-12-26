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

  LeanIn builds its transitive `netuv` extern library itself. LeanIn v0.34.0
  declares no `sc_tls` dependency of its own, so this package requires the
  shared `sc_tls` v0.9.0 TLS session directly. LeanIn v0.34.0 splits its core
  into the package-relative `leanin-core` package, which resolves as an
  inherited path package under this package's staged `leanin` tree. The
  WebSocket connection layer comes from the pinned `sc-http-lean` tree: its
  root `http` package and its sibling `«transport-leanin»` and
  `«websocket-leanin»` sub-packages are all required at the same revision.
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

/-! The shared `sc-http-lean` tree (v0.29.0, annotated tag object
`8d976b36ebe74de3d1b070fb1168aefa09baea40`, peeled commit
`b3e08795ea06af0ec02ef3d3d0487270b57b829f`) is pinned at one revision and
consumed as three packages: the root `http` package, plus the sibling
`«transport-leanin»` and `«websocket-leanin»` sub-packages that carry the
RFC 6455 WebSocket client (`WebSocketLeanin`) over the LeanIn HTTP carrier.
`http` is a pure library; the sub-packages supply the LeanIn carrier adapter
and the WebSocket client, and this package keeps the NATS protocol and the
shared `sc_tls` TLS session pin. Each sub-directory requirement materializes
the full sc-http-lean tree into its own `.lake/packages` directory, where its
sibling path requirements (`http` at `../..` and `«transport-leanin»` at
`../transport-leanin`) resolve inside that checked-out tree. -/
require http from git "https://github.com/scidonia/sc-http-lean.git" @ "b3e08795ea06af0ec02ef3d3d0487270b57b829f"

require «transport-leanin» from git "https://github.com/scidonia/sc-http-lean.git" @ "b3e08795ea06af0ec02ef3d3d0487270b57b829f" / "packages/transport-leanin"

require «websocket-leanin» from git "https://github.com/scidonia/sc-http-lean.git" @ "b3e08795ea06af0ec02ef3d3d0487270b57b829f" / "packages/websocket-leanin"

/-! `sc_tls` is the shared verified TLS session the LeanIn carrier's TLS paths
use. LeanIn v0.34.0 declares no `sc_tls` dependency of its own, so this package
requires it directly. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git" @ "v0.9.0"

/-! LeanIn is the concurrency runtime this package builds against, pinned to the
v0.34.0 release commit. It is required after the sc-http-lean packages so the
inherited `«leanin-core»` path entry from LeanIn's own manifest takes priority
over the copy each sc-http-lean sub-package carries, resolving
package-relatively at `.lake/packages/leanin/leanin-core`. -/
require leanin from git "https://github.com/scidonia/leanin" @ "49e73fd50da0d53ab2f9dbf07b659b24ef84397d"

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

/-! ## The cluster discovery and failover contract driver

Like the other contract drivers, the cluster driver is non-default: it is
built and run by target name once its root module is present, and it carries
the same system libraries. -/

lean_exe «nats-transport-leanin-contract-cluster» where
  root := `NatsTransportLeanInTest.ContractCluster
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
