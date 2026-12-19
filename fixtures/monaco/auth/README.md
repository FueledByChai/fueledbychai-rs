# Monaco sign-in answers

Hand-built answers to the requests of a delegated agent's sign-in, for
`crates/venues/fbc-venue-monaco`'s `tests/auth.rs` and `tests/no_leak.rs` (FBC-z72t). Nothing here
was recorded from Monaco, and no test sends anything to it; `SYNTHETIC` says where the values come
from.

Sources, cited below by name, each read 2026-12-18:

- **SPEC**: Monaco's OpenAPI document,
  <https://docs.0xmonaco.com/proto-openapi/api/openapi.yaml>. None of these answers lists a
  property as required, and every one is nullable but `VerifyResponse`'s `user`.
- **WALLETS**: <https://docs.0xmonaco.com/developers/accounts/wallets.md>: the challenge, the
  wallet's signature and `verify`, with an example of each. "`message` embeds the session public
  key".
- **AGENTS**: <https://docs.0xmonaco.com/developers/delegated-agents.md>: the two calls that open
  the session acting for an owner.
- **ERRORS**: <https://docs.0xmonaco.com/reference/errors.md>: the error envelope.

| File | Answers | Shape |
| - | - | - |
| `challenge.json` | `POST /api/v1/auth/challenge` | SPEC `ChallengeResponse`, WALLETS step 2 |
| `verify.json` | `POST /api/v1/auth/verify` | SPEC `VerifyResponse`, WALLETS step 4, with the optional `isNewUser` |
| `owners.json` | `GET /api/v1/delegated-agents/owners` | SPEC `ListDelegatedAgentOwnersResponse`: another owner's row, then the configured owner's |
| `session.json` | `POST /api/v1/delegated-agents/sessions` | SPEC `CreateDelegatedSessionResponse` |
| `refresh.json` | `POST /api/v1/auth/refresh` | SPEC `RefreshResponse` |
| `refusal.json` | a 403 to `verify` | ERRORS, with the `code` SPEC gives `verify_signature` for a wallet with no invite |

`expiresAt` is Unix seconds: a number in SPEC's `ChallengeResponse`, `VerifyResponse` and
`RefreshResponse`, a string of digits in `CreateDelegatedSessionResponse`, and an ISO 8601 time in
an owner's row. The files keep each as SPEC has it.

The instants fit a sign-in that starts at 1790000000123456789 ns (2026-09-21T14:13:20Z): the
challenge lasts five minutes, the agent's session 24 hours, the owner's delegation 14 days. The
tests make every other answer by changing these.
