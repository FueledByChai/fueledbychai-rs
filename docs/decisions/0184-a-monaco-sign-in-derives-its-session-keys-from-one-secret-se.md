# 0184 — A Monaco sign-in derives its session keys from one secret seed and the instant it starts at

Status: accepted
Date: 2026-12-18

## Context

FBC-z72t builds Monaco's sign-in. A Monaco session is an ed25519 public key that a sign-in
registers. Its private half then signs every request. A delegated agent's sign-in registers two:
the agent's own, then the one that acts for the owner (0180 item 3).

- A public key can be registered once. Monaco refuses one it already holds, and says to generate a
  fresh pair and start again (https://docs.0xmonaco.com/grpc/protos/auth.md, `Verify`). Its page on
  delegated sessions asks for a freshly generated key too
  (https://docs.0xmonaco.com/grpc/protos/delegated-agents.md).
- The ticket was drafted with both session keys handed over in `Secrets`. Keys kept that way work
  for one sign-in. The next start of the process, or a sign-in after a lost session, is refused.
- A codec draws no randomness and reads no clock (0002). A replay must sign as the live session did
  (0006, 0048).

## Decision

1. **One secret seed.** The consumer hands over 32 random bytes in `Secrets` (0043), beside the
   agent wallet's key. It hands over no session key.
2. **Each sign-in derives both of its keys.** Each key's private half is the HMAC-SHA-256, under the
   seed, of a fixed label naming this use, which of the two keys it is, and the wall-clock instant
   the sign-in started at. That instant is the one in the `EncodeCtx` its first request was built
   from, in nanoseconds. Two sign-ins start at different instants, so their keys differ.
3. **The keys stay in memory.** They live in the sign-in and the session that derived them, and the
   stored keys are wiped when dropped. Nothing writes them anywhere. A live session is kept across
   reconnects and refreshed before it expires. Every process start signs in afresh.
4. **The seed is a credential of the same rank as the agent wallet's key.** Whoever holds it and
   knows, even roughly, when a sign-in started can work out that session's keys. It is read, held
   and redacted under 0009 and 0043. It is used for nothing else. A seed of zeros, or one equal to
   the agent wallet's key, is refused.
5. **Two identifying values stay readable in the journal, because the answers are judged by them**
   (0028): the session public key inside the message the wallet signs, with the character on each
   side of it, and the owner's Monaco id. Neither opens anything without a private key. Field names,
   the client id, timestamps, expiries and whether a delegation is active stay readable too, and so
   does a refusal's code: up to 40 capitals, digits and underscores under a name Monaco uses for
   one. Every other value is kept only as a keyed hash: signatures, public keys in headers and
   bodies, the nonce, the rest of the message, the agent's address, names, and every other id.
6. **The wallet signs only a message that names this sign-in's own session key**, is at most 4,096
   bytes long and has not expired. Monaco does not publish the message's text, so the rest of it is
   not checked. Whoever can answer as Monaco can therefore have the wallet sign any text that holds
   that key. The form of the signature (EIP-191) is one no transaction has, but such a text could be
   a login to another site. So the agent's wallet is used for signing in to Monaco and for nothing
   else.

## Alternatives

- **Both session keys in `Secrets`, made fresh by the consumer for each run.** Every consumer and
  sample would have to generate keys, and a session lost while trading could not be signed in again
  without a restart.
- **Randomness drawn in the crate.** A replay could not sign alike, and a codec would read a source
  outside its inputs.
- **Randomness handed over in `EncodeCtx`.** It would change the contract every venue shares for one
  venue's need, and the journal, which records each context, would hold key material.
- **Deriving from the agent wallet's key.** One secret fewer, but one key for two purposes, and a
  wallet key kept in a signing device could not be used that way.
- **Keeping one session for every process that needs it, as Monaco advises.** The private half would
  have to be stored and shared. One quoter runs for each market and account here, so there is
  little to share.

## Consequences

- The owner makes one more secret for each agent wallet, and keeps that wallet for Monaco alone.
- The journal records when each sign-in started. The journal and the seed together give every
  session key of that journal, so they are not stored in the same place. The journal alone gives
  none.
- A replay of an order-entry journal needs the seed it was recorded under. With another seed the
  keys differ, the journaled challenge is refused, and nothing after it replays.
- Two sign-ins started at the same nanosecond under one seed would derive the same keys. So would
  one started after the wall clock stepped back to an earlier start. Monaco would refuse the
  second, and its next try derives new ones.
- Nothing closes a session that is no longer used. It stays open at Monaco until it expires, at most
  24 hours later, the agent's own included. Its keys are gone from memory by then.
- A sample reads two secrets from the environment, the agent wallet's key and the seed (FBC-hwz4).

## What would show this was wrong

- Monaco refusing a derived key that was never registered.
- Monaco documenting that a key may be registered again, which would make the derivation needless.
- A need to share one session between processes, which a key derived from an instant does not allow.
