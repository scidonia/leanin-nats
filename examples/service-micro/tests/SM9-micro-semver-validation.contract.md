# Invalid semantic versions are refused with their rule message

### SM9 — Invalid semantic versions are refused with their rule message

- **Actor:** a service integrator configuring a micro service.
- **Boundary:** the public `Nats.Service.Micro.build` configuration call.
- **Given:** a definition with name `"contract-micro"`, no endpoints and a clock
  the fixture supplies; for each refusal vector, the same definition with
  `version` set to `""`, `"1.2"`, `"1.2.3.4"`, `"01.2.3"`, `"1.02.3"`,
  `"1.2.03"`, `"v1.2.3"`, `"1.2.3-"`, `"1.2.3+"`, `"1.2.3-01"`,
  `"1.2.3-alpha..1"`, `"1.2.3+build..1"`, `"1.2.3-alpha_1"`, `" 1.2.3"`,
  `"1.2.3 "`, `"1.2.3+meta+more"` or `"1.2.3-alpha+"`; for each acceptance
  control, the same definition with `version` set to `"0.0.0"`, `"1.2.3"`,
  `"10.20.30"`, `"1.2.3-0"`, `"1.2.3-alpha"`, `"1.2.3-alpha.1"`,
  `"1.2.3-0.3.7"`, `"1.2.3-x.7.z.92"`, `"1.2.3-01a"`, `"1.2.3-alpha-beta"`,
  `"1.2.3--"`, `"1.2.3+build"`, `"1.2.3+001"`,
  `"1.2.3-alpha.1+build.1"` or `"1.2.3-x-y.z+build-meta.1"`.
- **When:** the integrator calls `Micro.build` on each definition.
- **Then:** each invalid version returns `Except.error` whose
  `Micro.BuildError.message` is exactly
  `s!"the service version {version} is not a valid semantic version"`; each
  SemVer-valid version returns `Except.ok` for a micro service subscribed to the
  nine default subjects.

**Why:** the service version is part of the identity every discovery response
reports, and a malformed semantic version cannot be carried through the
protocol's version field. Refusal must be bound to the configured version and
its rule rather than to any failure; the acceptance controls change only the
version and establish that prerelease and build metadata forms still build.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition, the scripted clock, and the exact-message refusal and nine-subject
acceptance relations. No broker, connection or external service is involved.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM9

A passing run prints one `PASS SM9 …` line and exits 0; a failing run prints one
`FAIL SM9 …` line naming the observation and exits 1.
