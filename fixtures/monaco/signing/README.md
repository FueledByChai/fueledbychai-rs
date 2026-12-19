# Monaco signing vectors

What `crates/venues/fbc-venue-monaco` holds its signer (`src/sign`) to (FBC-z72t), byte for byte.
`tests/signing.rs` reads every file; `tests/auth.rs` and `tests/no_leak.rs` take their keys from
`derived.tsv`. `SYNTHETIC` says where every value comes from. Lines starting with `#` are comments,
and the first other line names the tab-separated columns.

## Published vectors

Each page read 2026-12-18.

| File | What | Source |
| - | - | - |
| `ed25519.tsv` | tests 1, 2, 3, 1024 and SHA(abc): private half, public key, message, signature | RFC 8032 section 7.1, <https://www.rfc-editor.org/rfc/rfc8032.txt> |
| `request.tsv` | a signed `POST /api/v1/orders/cancel`: its body, the body's SHA-256, the timestamp and the signature | Monaco, <https://docs.0xmonaco.com/reference/http-message-signatures.md>, Worked example |
| `eip191.tsv` | `accounts.sign('Some data', ...)`: key, address, message hash and signature, v 28 | web3.js 1.10.0, <https://web3js.readthedocs.io/en/v1.10.0/web3-eth-accounts.html#sign> |
| `eip55.tsv` | eight addresses in mixed case: all capitals, all lowercase and normal | <https://eips.ethereum.org/EIPS/eip-55>, Test Cases |

Monaco publishes no vector for the WebSocket's `Authenticate`, whose text is on
<https://docs.0xmonaco.com/reference/websockets.md>, and none for a wallet's signature of a
challenge.

## Derived vectors

`derived.tsv` holds decision 0184's derivation for a synthetic seed, and what the session keys it
gives sign. `oracle.py` wrote it. It uses Python's standard library only, with ed25519 as RFC 8032
section 6 illustrates it and Keccak-256 and secp256k1 written out, so no crate the signer uses is
behind an expected value here. It was run on 2026-12-18 with Python 3.9.6:

```
python3 -I fixtures/monaco/signing/oracle.py
```

It first checks itself against the published files above, then writes `derived.tsv`. Run again it
writes the same file. The check never runs it.

- The header has the seed and the wallet's key, each with the phrase it is the SHA-256 of, and the
  wallet's EIP-55 address.
- Each row is one key: `role` (`agent`, the agent's own session, or `owner`, the one that acts for
  the owner), `started_ns` (the instant its sign-in started at, in nanoseconds since the Unix
  epoch), `private_key` and `public_key`.
- `private_key` is HMAC-SHA-256 under the seed of 40 bytes: the 31 ASCII bytes of
  `fbc-venue-monaco session key v1`, one byte for the role (1 agent, 2 owner), and `started_ns` as a
  signed 64-bit big-endian integer.
- `timestamp_ms` is that instant in whole milliseconds, rounded down. `ws_auth_signature` is the
  key's over the `Authenticate` text at it, and `get_signature` over a `GET` of `get_path`, which
  has a query, with no body.

The instants are the sign-ins of `tests/auth.rs` (the first, one nanosecond later, 5 and 10 seconds
later), then zero, one nanosecond before the epoch, and the last instant there is.
