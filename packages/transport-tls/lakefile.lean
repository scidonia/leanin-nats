import Lake
open System Lake DSL

/-!
  The `transport-tls` package.

  This package owns the repository's OpenSSL TLS stream for direct TCP
  `tls://`.  It has no dependency on the NATS core: a transport hands it an
  already-connected socket and receives a plaintext stream over a peer whose
  certificate chain and host name were verified.  `transport-tcp` uses it for
  direct `tls://` after the server's plaintext `INFO`; `wss://` uses the
  `sc_tls` session from `sc-tls-lean` through the pinned `sc-http-lean` client,
  and the stream itself is transport-neutral.

  The package needs one native target: an object file compiled from
  `NatsTransportTls/OpenSSL.c`, a static archive built from it, and the library
  that links that archive with `-lssl -lcrypto`.  The C bridge does not touch
  the socket; it drives an OpenSSL session over memory buffers, so the socket
  stays Lean's asynchronous IO.  The archive and its libraries are attached to
  `NatsTransportTls`, which is what a consumer links against.

  The C compiler is the one the dev shell and the flake check put on `PATH`
  (`cc`), and OpenSSL's headers and libraries come from the same environment.
-/

package «transport-tls» where
  version := v!"0.1.0"
  license := "Apache-2.0"
  licenseFiles := #["../../LICENSE"]

/-! ## The OpenSSL bridge -/

input_file openssl_c where
  path := "NatsTransportTls" / "OpenSSL.c"
  text := true

target openssl_o pkg : FilePath := do
  let srcJob ← openssl_c.fetch
  let oFile := pkg.buildDir / "c" / "OpenSSL.o"
  let weakArgs := #["-I", (← getLeanIncludeDir).toString]
  buildO oFile srcJob weakArgs #["-fPIC"] "cc"

target libnats_transport_tls pkg : FilePath := do
  let oFile ← openssl_o.fetch
  let name := nameToStaticLib "nats_transport_tls"
  buildStaticLib (pkg.staticLibDir / name) #[oFile]

/-! ## The Lean library

`NatsTransportTls.TLS` is the public module (its namespace is
`Nats.Transport.TLS`).  The root module and module prefix are distinct from a
consumer's own `NatsTransport` library: two packages must not both claim the
same module prefix, or Lake resolves one package's module inside the other. -/

@[default_target]
lean_lib NatsTransportTls where
  globs := #[.one `NatsTransportTls, .submodules `NatsTransportTls]
  moreLinkObjs := #[libnats_transport_tls]
  moreLinkArgs := #["-lssl", "-lcrypto"]
