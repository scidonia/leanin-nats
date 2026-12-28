/-
  The JetStream API prefix: the root subject every JetStream API request is
  addressed under.

  A server with no configured domain serves the API on `$JS.API`, the default
  prefix.  A server configured with `jetstream { domain: <name> }` serves it
  on `$JS.<name>.API`, and an account can import or remap the API under any
  dotted-token prefix such as `$JS.MINE.API`.  Every API subject builder
  derives its subject from an `ApiPrefix` through `ApiPrefix.subject`, so the
  default stays byte-identical to `$JS.API...` and a configured prefix
  addresses the configured root.

  Construction is checked: `ofDomain?` accepts one valid subject token as the
  domain, and `ofPrefix?` accepts one or more valid tokens separated by
  periods.  The server's reserved domain names are left to the server.

  The module is pure and imports only the subject grammar: it carries no JSON,
  transport, or IO dependency.
-/
import Nats.Subject

namespace Nats
namespace JetStream

/-- A JetStream API root subject without a trailing period.

Construct one with `ApiPrefix.default`, `ApiPrefix.ofDomain?` or
`ApiPrefix.ofPrefix?`; `ApiPrefix.prefix` reads the root subject and
`ApiPrefix.subject` appends a route suffix to it. -/
structure ApiPrefix where
  private prefixValue : String
  deriving DecidableEq, BEq

namespace ApiPrefix

/-- The root subject `$JS.API`, the API address of a server with no configured
domain. -/
def default : ApiPrefix := ⟨"$JS.API"⟩

/-- The default root, chosen when no prefix is configured. -/
instance : Inhabited ApiPrefix := ⟨default⟩

/-- The root subject without a trailing period, such as `$JS.API` or
`$JS.X.API`. -/
def «prefix» (apiPrefix : ApiPrefix) : String := apiPrefix.prefixValue

/-- The subject for a route suffix under this prefix: the prefix, a period,
and the suffix.  A default prefix and `STREAM.CREATE.ORDERS` give
`$JS.API.STREAM.CREATE.ORDERS`. -/
def subject (apiPrefix : ApiPrefix) (suffix : String) : String :=
  apiPrefix.prefix ++ "." ++ suffix

/-- Build the prefix for a domain-configured server: `$JS.<domain>.API`.

The domain must be a single subject token: an empty domain, a domain carrying
a period, a space or a control character, and either wildcard are refused.
The server's reserved domain names (`ACK`, `FC`, `EVENT`, `SNAPSHOT`) are not
checked here and remain a server refusal. -/
def ofDomain? (domain : String) : Except String ApiPrefix :=
  if isToken domain then
    pure ⟨"$JS." ++ domain ++ ".API"⟩
  else
    throw s!"{repr domain} is not a JetStream domain name: a domain name is a \
      single nonempty printable ASCII subject token without spaces, periods, or wildcards"

/-- Build an API prefix from its root subject, such as `$JS.API`, `$JS.X.API`
or a remapped prefix like `$JS.MINE.API`.

The prefix must have at least one token and every period-separated token must
be a valid subject token: an empty prefix, a leading, trailing or doubled
period, whitespace or control characters, and either wildcard are refused. -/
def ofPrefix? («prefix» : String) : Except String ApiPrefix :=
  match splitTokens «prefix» with
  | [] =>
    throw s!"{repr «prefix»} is not a JetStream API prefix: an API prefix must \
      have at least one subject token"
  | tokens =>
    if tokens.all isToken then
      pure ⟨«prefix»⟩
    else
      throw s!"{repr «prefix»} is not a JetStream API prefix: every \
        period-separated token must be a nonempty printable ASCII subject \
        token without spaces or wildcards"

/-- The prefix shown as its root subject string. -/
instance : Repr ApiPrefix where
  reprPrec apiPrefix _ := repr apiPrefix.prefix

end ApiPrefix

end JetStream
end Nats
