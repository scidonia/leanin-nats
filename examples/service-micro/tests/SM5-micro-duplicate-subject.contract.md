# Duplicate endpoint subjects are refused with their typed subject

### SM5 — Duplicate endpoint subjects are refused with their typed subject

- **Actor:** a service integrator configuring a micro service.
- **Boundary:** the public `Nats.Service.Micro.build` configuration call.
- **Given:** a definition whose endpoint list has two endpoints with different
  names and the same exact subject; a clock the fixture supplies.
- **When:** the integrator calls `Micro.build` on that definition.
- **Then:** the result is `Except.error` carrying `BuildError.duplicateSubject`,
  and the constructor's subject is exactly the shared endpoint subject; the
  result is not a successfully built service.

**Why:** the exact-key service maps a subject to at most one handler, so two
endpoints claiming one subject cannot both be reachable. Accepting the
definition would silently drop one endpoint and leave its advertised route and
its counters unfed, while `INFO` described both. The typed constructor and the
subject it carries let a caller report or branch on the condition without
matching message text, and binding the subject to the configured one keeps the
refusal about this definition rather than about a generic failure.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition with the two colliding endpoints, the scripted clock, and the typed
result relation. No broker, connection or external service is involved.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM5

A passing run prints one `PASS SM5 …` line and exits 0; a failing run prints one
`FAIL SM5 …` line naming the observation and exits 1.
