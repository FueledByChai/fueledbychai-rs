# 0202 — TLS moves from ring to aws-lc-rs, offering the post-quantum key exchange first, amending 0020

Status: accepted
Date: 2026-12-30

## Context

rustls needs a crypto provider, and 0020 chose ring over rustls' own default, aws-lc-rs, because aws-lc-rs needed cmake
and a larger C build and bought nothing the venues need. Those reasons no longer hold (FBC-l0pf).

- rustls 0.23.48 deprecates `rustls::crypto::ring::default_provider()`, since ring has no post-quantum key exchange,
  and puts P-384 first among the classical groups of both providers. The check refuses a deprecated call, so the pin
  stopped at 0.23.47 until this was decided, and a security fix in a later version would have forced the decision.
- aws-lc-rs needs no cmake, Go or bindgen for a build that is not FIPS, only a C/C++ compiler, as its README says. It
  already said so when 0020 was written, so 0020's reason was out of date. Here the workspace built with no cmake installed.
- Every venue host tried takes the post-quantum exchange. On 2026-12-30, 14 public hosts of Paradex, Hibachi, Monaco,
  GRVT, QFEX and Binance USD-M each completed 10 of 10 handshakes on X25519MLKEM768 with no second round trip. A
  handshake took the same time as with ring, within what the network varies.

Measured on the owner's Mac (Apple silicon) with rustls 0.23.49, both providers in one program, in memory, medians:

| | ring | aws-lc-rs |
|---|---|---|
| Encrypting a 250-byte message, AES-128-GCM | 158 ns | 169 ns |
| Decrypting a 250-byte message, AES-128-GCM | 190 ns | 195 ns |
| Encrypting a 2,000-byte message, AES-128-GCM | 401 ns | 341 ns |
| Decrypting a 2,000-byte message, AES-128-GCM | 458 ns | 388 ns |
| The client's own processor time for a handshake, on the group the venue hosts chose: X25519 with ring, X25519MLKEM768 with aws-lc-rs | 104 µs | 121 µs |

So a small message costs about 10 ns more, a large one less, and a handshake about 17 µs more, beside a round trip of
many milliseconds. The handshakes used one self-signed certificate; a venue's chain costs more to verify with either
provider. The deployment machine was not measured.

## Decision

This replaces 0020's choice of provider and its version pins. The rest of 0020 stands: TLS on the connector's stream,
the trust anchors, hostname verification, the errors, and a client configuration that names its provider itself, with
no process-wide default.

1. **The provider is aws-lc-rs**, without its `fips` feature. No build of the workspace compiles ring any more; `Cargo.lock`
   still names it, as an optional dependency of rustls-webpki that nothing here turns on.
2. **The key-exchange groups offered are, in this order,** X25519MLKEM768, X25519, P-256, P-384. `fbc-runtime` names
   them itself, so moving rustls changes neither the groups nor their order. X25519MLKEM768 joins the classical X25519
   with the post-quantum ML-KEM-768, so traffic recorded today stays closed unless both are broken. The other three
   keep the order they had under 0020.
3. **The pins** are `rustls =0.23.49` (`aws_lc_rs`, `std`, `tls12`), `tokio-rustls =0.26.6` (`aws_lc_rs`, `tls12`),
   `webpki-roots =1.0.9`, unchanged, and test-only `rcgen =0.14.10` (`aws_lc_rs`).
4. **The C library is the one aws-lc-sys bundles**, at the version `Cargo.lock` fixes. By default its build script links
   an AWS-LC installed on the machine when it finds one, so two machines could run different versions, which is why 0020
   rejected a system OpenSSL. `.cargo/config.toml` sets `AWS_LC_SYS_USE_SYSTEM=0` for every cargo run inside this
   checkout, the check and CI included, over that variable's value in the environment. Three things still ask for
   another library: cargo run from outside the checkout, which does not read that file; the build script's per-target
   form of the variable; and an install named in `AWS_LC_SYS_SYSTEM_DIR`, which fails the build.
5. **The tests hold** the four groups in their order, that cargo sets that variable, and that a server taking only one of them still connects: on
   X25519MLKEM768 or X25519 with one round trip, on P-256 or P-384 with a second.

## Alternatives

- **Stay on ring**, allowing the deprecated call in one place and naming the groups: rejected. It works today, but rustls
  is moving away from it, and a forced move could come together with an urgent security fix.
- **The provider's default order**, P-384 before X25519: rejected. It would change with rustls, and it puts the slower
  classical group first.
- **The classical groups alone, on aws-lc-rs:** rejected. It would make the first message about 1,200 bytes smaller and a
  handshake about 20 µs cheaper, and give up the protection for nothing the venues need.
- **aws-lc-rs' FIPS build:** rejected. It needs cmake and Go, and no venue asks for it.

## Consequences

- The first build of a checkout compiles a larger C library. The licences are all on 0017's allowlist.
- A consumer that takes these crates by git tag does not inherit `.cargo/config.toml`. To fix the version of the C library
  it sets `AWS_LC_SYS_USE_SYSTEM=0` in its own.
- Which of the four groups get a key in the first message stays rustls' own choice, which a later version may change:
  today the first post-quantum group and the first classical one.
- The client's first message grows from about 230 to about 1,460 bytes, so it may take two network packets.
- rustls remembers, per connector and host name, the group a server last took, and offers a key for that one alone at
  the next handshake. A server that changes its group costs one more round trip, once.
- No order's signature changes: no venue's signer used ring.
- Moving any of these crates stays a ticket of its own (0020).

## What would show this was wrong

- A venue, or a proxy in front of one, that fails or stalls on the larger first message.
- On the deployment machine, messages or handshakes measurably slower than with ring.
- A supported machine on which aws-lc-rs does not build with a C/C++ compiler alone.
