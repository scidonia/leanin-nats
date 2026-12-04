# Reserved discovery subjects are refused

### SM6 — Reserved discovery subjects are refused

- **Actor:** a service integrator configuring a micro service.
- **Boundary:** the public `Nats.Service.Micro.build` configuration call.
- **Given:** a definition with one endpoint whose exact subject is a discovery
  subject the build generates — the root form `$SRV.INFO`, which every build
  subscribes whatever instance id it chooses; a clock the fixture supplies.
- **When:** the integrator calls `Micro.build` on that definition.
- **Then:** the result is `Except.error` carrying `BuildError.reservedSubject`,
  and the constructor's subject is exactly that configured subject; the result
  is not a successfully built service.

**Why:** a discovery subject is answered by the protocol's own handler. An
endpoint configured on the same exact key would shadow that handler or be
silently unreachable, depending on ordering, so the service must refuse the
collision before it constructs a responder rather than resolve it by precedence.
The root form is generated for every build independent of the instance id, which
makes the collision a property of the configuration rather than of a particular
run. The typed constructor and the exact subject are what let the caller report
the offending endpoint without matching message text.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition whose endpoint subject is `$SRV.INFO`, the scripted clock, and the
typed result relation. No broker, connection or external service is involved.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM6

A passing run prints one `PASS SM6 …` line and exits 0; a failing run prints one
`FAIL SM6 …` line naming the observation and exits 1.
