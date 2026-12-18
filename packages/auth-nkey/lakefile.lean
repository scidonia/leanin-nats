import Lake
open System Lake DSL

/-!
  The `leanin-nats-auth-nkey` package.

  Lake's TOML configuration has no key for registering a C source, so this
  package uses the Lean DSL's native targets: an object file compiled from
  `NatsAuthNKey/OpenSSL.c`, a static archive built from it, and a Lean library
  that links the archive and `-lcrypto`.  The archive and the crypto library are
  attached to `NatsAuthNKey`; the core package gains no dependency, and the
  transport package is not involved.

  The C compiler is the one the dev shell and the flake check put on `PATH`
  (`cc`), and OpenSSL's headers and library come from the same environment.
-/

package «leanin-nats-auth-nkey» where
  license := "Apache-2.0"
  licenseFiles := #["../../LICENSE"]

require «leanin-nats» from "../.."

/-! ## The OpenSSL bridge -/

input_file openssl_c where
  path := "NatsAuthNKey" / "OpenSSL.c"
  text := true

target openssl_o pkg : FilePath := do
  let srcJob ← openssl_c.fetch
  let oFile := pkg.buildDir / "c" / "OpenSSL.o"
  let weakArgs := #["-I", (← getLeanIncludeDir).toString]
  buildO oFile srcJob weakArgs #["-fPIC"] "cc"

target libnatsauthnkey pkg : FilePath := do
  let oFile ← openssl_o.fetch
  let name := nameToStaticLib "natsauthnkey"
  buildStaticLib (pkg.staticLibDir / name) #[oFile]

/-! ## The Lean libraries and the check executable -/

@[default_target]
lean_lib NatsAuthNKey where
  moreLinkObjs := #[libnatsauthnkey]
  moreLinkArgs := #["-lcrypto"]

@[default_target]
lean_lib NatsAuthNKeyTest

@[default_target]
lean_exe «nats-auth-nkey-test» where
  root := `NatsAuthNKeyTest
