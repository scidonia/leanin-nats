import Lake
open System Lake DSL

/-!
  The `transport-ws` package.

  The WebSocket carrier needs one native target: an object file compiled from
  `NatsTransport/WS/OpenSSL.c`, a static archive built from it, and the library
  that links that archive with `-lssl -lcrypto`.  The C bridge does not touch
  the socket; it drives an OpenSSL session over memory buffers, so the socket
  stays Lean's asynchronous IO.  The archive and its libraries are attached to
  `NatsTransportWs`, which is what both the library and the check executable
  link against.

  The C compiler is the one the dev shell and the flake check put on `PATH`
  (`cc`), and OpenSSL's headers and libraries come from the same environment.
-/

package «transport-ws» where
  version := v!"0.1.0"
  license := "Apache-2.0"
  licenseFiles := #["../../LICENSE"]
  -- The package is built and checked against the repository's Lean 4.35.0 even
  -- though the pinned `leanws` release declares 4.36.0.  That is a tested local
  -- exception: the pin was built under 4.35.0 and shown to exchange WebSocket
  -- traffic with `nats-server` 2.15.3.  Without this, `lake update` would raise
  -- the package's toolchain to the dependency's declared version.
  fixedToolchain := true

/-! The core is a path dependency, so a package build elaborates it from this
checkout rather than from a registry copy.  The WebSocket protocol library is a
git pin: outside Nix the source is fetched once into this package's own
`.lake/packages` directory. -/
require nats from "../.."

require leanws from git "https://github.com/theoriclabs/leanws" @ "f7619d85534f33309e328ee0da40d90089efcfcd"

/-! ## The OpenSSL bridge -/

input_file openssl_c where
  path := "NatsTransport" / "WS" / "OpenSSL.c"
  text := true

target openssl_o pkg : FilePath := do
  let srcJob ← openssl_c.fetch
  let oFile := pkg.buildDir / "c" / "OpenSSL.o"
  let weakArgs := #["-I", (← getLeanIncludeDir).toString]
  buildO oFile srcJob weakArgs #["-fPIC"] "cc"

target libnats_transport_ws_tls pkg : FilePath := do
  let oFile ← openssl_o.fetch
  let name := nameToStaticLib "nats_transport_ws_tls"
  buildStaticLib (pkg.staticLibDir / name) #[oFile]

/-! ## The Lean libraries and the check executable

The library's root module sits beside the library directory, and the transport
modules live under `NatsTransport/WS`.  The package's checks drive a broker, so
they are a separate library and executable rather than default `lake build`
steps of the library itself. -/

@[default_target]
lean_lib NatsTransportWs where
  globs := #[.one `NatsTransportWs, .submodules `NatsTransport]
  moreLinkObjs := #[libnats_transport_ws_tls]
  moreLinkArgs := #["-lssl", "-lcrypto"]

@[default_target]
lean_lib NatsTransportWsTest

@[default_target]
lean_exe «nats-transport-ws-test» where
  root := `NatsTransportWsTest.Main

/-! The `wss://` Channel contract is a compiled driver, built and run by target
name.  It is not a default target: a plain `lake build` builds the libraries and
the check executable above, and this driver is built only when it is requested
and its root module is present. -/
lean_exe «nats-transport-ws-contract-wss-channel» where
  root := `NatsTransportWsTest.ContractWssChannel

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
library or the 17-check executable depends on it.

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

lean_exe «nats-transport-ws-contract-wss-terminated» where
  root := `NatsTransportWsTest.ContractWssTerminatedClient
  moreLinkObjs := #[libnats_transport_ws_contract_terminator]
