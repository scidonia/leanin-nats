import Lake
open System Lake DSL

/-!
  The `transport-ws` package.

  The `ws://` and `wss://` carriers run over the shared `websocket-std` package
  from `sc-http-lean` v0.15.0 (`31f2227`).  That client owns resolution, TCP, the verified
  TLS session, the upgrade, and the RFC 6455 frame and message layer, so this
  package keeps only the NATS-specific adapter: one binary message per NATS
  buffer, the channel's error classification, and the read loop's stop path.
  The `wss://` session is the shared `sc_tls` v0.6.0 library, required directly
  below, so the TLS release on this path is this package's choice rather than
  an accident of the WebSocket client's graph.

  The one native target left here is test-only: the TLS terminator built from
  `NatsTransportWsTest/ContractWssTerminator.c` and linked only into the WSS3
  contract executable.  The C compiler is the one the dev shell and the flake
  check put on `PATH` (`cc`), and OpenSSL's headers and libraries come from the
  same environment through the shared session's link settings.
-/

package «transport-ws» where
  version := v!"0.1.0"
  license := "Apache-2.0"
  licenseFiles := #["../../LICENSE"]
  -- The package is built and checked against the repository's Lean 4.35.0, and
  -- so is every dependency in this workspace.  Pinning the toolchain keeps a
  -- future dependency's declared version from raising it silently.
  fixedToolchain := true

/-! The core is a path dependency, so a package build elaborates it from this
checkout rather than from a registry copy.  The WebSocket client is a git pin:
outside Nix the source is fetched once into this package's own `.lake/packages`
directory, and the subdirectory names the package inside that repository. -/
require nats from "../.."

require «websocket-std» from git "https://github.com/scidonia/sc-http-lean.git" @ "31f2227d747e97438603d1ab483d6ed71c7bafb6" / "packages/websocket-std"

/-! The verified TLS session the carrier's `wss://` route runs through.  A
direct requirement overrides the `sc_tls` release the pinned WebSocket client's
graph carries, so every TLS decision on this path is the shared v0.6.0
session's.  The source is a git pin: outside Nix the checkout is fetched once
into this package's own `.lake/packages` directory, and the offline check
stages the same source there. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git" @ "v0.6.0"

/-! ## The Lean libraries and the check executable

The library's root module sits beside the library directory, and the transport
modules live under `NatsTransport/WS`.  The package's checks drive a broker, so
they are a separate library and executable rather than default `lake build`
steps of the library itself.  Every executable below links the shared TLS
session bridge that the WebSocket carrier's `wss://` route uses, so each one
carries the OpenSSL libraries that bridge's symbols need. -/

/-- The OpenSSL libraries the shared session bridge wraps.  The dependency
declares the bridge archive as an external library, which Lake links into a
dependent's executables; these are the native libraries its symbols need. -/
def opensslLinkArgs : Array String := #["-lssl", "-lcrypto"]

@[default_target]
lean_lib NatsTransportWs where
  globs := #[.one `NatsTransportWs, .submodules `NatsTransport]

@[default_target]
lean_lib NatsTransportWsTest

@[default_target]
lean_exe «nats-transport-ws-test» where
  root := `NatsTransportWsTest.Main
  moreLinkArgs := opensslLinkArgs

/-! The `wss://` Channel contract is a compiled driver, built and run by target
name.  It is not a default target: a plain `lake build` builds the libraries and
the check executable above, and this driver is built only when it is requested
and its root module is present. -/
lean_exe «nats-transport-ws-contract-wss-channel» where
  root := `NatsTransportWsTest.ContractWssChannel
  moreLinkArgs := opensslLinkArgs

/-! ## The `wss://` client contracts

Both contracts run the public client against a real `nats-server`, and differ
only in how TLS gets in front of it.

The direct contract (`wss://` straight to a TLS listener) points the client at
the broker's own TLS listener, so it needs no native code of its own.

The pre-terminated contract reaches a `no_tls:true` listener through a TLS
terminator built from `NatsTransportWsTest/ContractWssTerminator.c`.  The
terminator binds a loopback port, completes the TLS handshake with the client,
and forwards the decrypted bytes to the broker's plaintext WebSocket port; it
parses neither WebSocket nor NATS, so the client still speaks both protocols end
to end with the real broker.  That terminator archive is linked into the
terminated executable only, never into `NatsTransportWs`, so nothing in the
library or the 19-check executable depends on it.

Both executables and the terminator archive are non-default: a plain
`lake build` neither builds them nor requires the driver or C file to exist.
Each is built by name once its source modules, and for the terminated
executable its terminator C file, are present; nothing reads them before that. -/
input_file contract_wss_terminator_c where
  path := "NatsTransportWsTest" / "ContractWssTerminator.c"
  text := true

target contract_wss_terminator_o pkg : FilePath := do
  let srcJob ← contract_wss_terminator_c.fetch
  let oFile := pkg.buildDir / "c" / "ContractWssTerminator.o"
  let weakArgs := #["-I", (← getLeanIncludeDir).toString]
  buildO oFile srcJob weakArgs #["-fPIC"] "cc"

target libnats_transport_ws_contract_terminator pkg : FilePath := do
  let oFile ← contract_wss_terminator_o.fetch
  let name := nameToStaticLib "nats_transport_ws_contract_terminator"
  buildStaticLib (pkg.staticLibDir / name) #[oFile]

lean_exe «nats-transport-ws-contract-wss-direct» where
  root := `NatsTransportWsTest.ContractWssClient
  moreLinkArgs := opensslLinkArgs

lean_exe «nats-transport-ws-contract-wss-terminated» where
  root := `NatsTransportWsTest.ContractWssTerminatedClient
  moreLinkObjs := #[libnats_transport_ws_contract_terminator]
  moreLinkArgs := opensslLinkArgs

/-! The typed-TLS-error contract compiles its driver into its own executable,
so it runs as a binary against real loopback peers and stays out of the fast
scenario drivers.  It is non-default like the three contracts above: a plain
`lake build` neither builds it nor requires its root module or fixtures to
exist, and it is built by name once they do. -/
lean_exe «nats-transport-ws-contract-wss-tls-errors» where
  root := `NatsTransportWsTest.ContractWssTlsErrors
  moreLinkArgs := opensslLinkArgs
