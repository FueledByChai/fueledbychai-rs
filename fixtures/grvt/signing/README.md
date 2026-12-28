# GRVT signing vectors

What `crates/venues/fbc-venue-grvt` holds its order signer (`src/sign`) to (FBC-z0mi), byte for
byte. `tests/signing.rs` reads both files; `tests/auth.rs` and `tests/no_leak.rs` take their key
from `orders.tsv`. `SYNTHETIC` says where every value comes from. Lines starting with `#` are
comments, and the first other line names the tab-separated columns.

An order is signed as EIP-712 typed data. No page of GRVT's gives its exact form, so its source is
GRVT's Python SDK, <https://github.com/gravity-technologies/grvt-pysdk> at commit `bb77839e`
(Apache-2.0), read 2026-12-26:

- the domain and the `Order` and `OrderLeg` types: `EIP712_ORDER_MESSAGE_TYPE` and
  `get_EIP712_domain_data` in `grvt_raw_signing.py`;
- the numbers for good till time (1) and immediate or cancel (3), the size scaled by the market's
  `base_decimals` and the price by 10^9 on every market: the same file.

## Published vectors

`published.tsv` is transcribed from two of that SDK's tests, at the same commit:

| Rows | Source |
| - | - |
| `intermediate steps 1` and `2` | `test_grvt_raw_signing_intermediate_steps.py`: the scaled numbers, the domain separator, the struct hash, the digest, the signature and the signer's address |
| `order table 1` and `2` | `test_grvt_raw_signing.py`, `test_sign_order_table`: the signature alone, under another key |

A `-` is a value the file does not give. The keys are GRVT's published test keys, on chain 326, and
no account of anyone's. The table's next two orders are left out: their sizes and prices are finer
than the message holds, and the SDK rounds them down to the second order's. The signer here refuses
them, and `tests/signing.rs` says so.

## Orders signed here

`orders.tsv` holds orders on a synthetic key. `oracle.py` wrote it. It uses Python's standard
library only, with Keccak-256, EIP-712, secp256k1 and RFC 6979 written out from their own texts, so
neither the crates the signer uses nor GRVT's SDK is behind an expected value here. It was run on
2026-12-27 with Python 3.9.6, in about 15 seconds:

```
python3 -I fixtures/grvt/signing/oracle.py
```

It first computes every value of `published.tsv` and stops if one differs, then writes
`orders.tsv`. Run again it writes the same file. The check never runs it.

- The header has the key, the phrase it is the SHA-256 of, and its EIP-55 address, which has a
  letter on each side of the bound that decides its case.
- The first row is a plain order, and each after it changes one thing or more, which `name` says:
  the side, good till time without post-only, immediate or cancel, reduce-only, a hash of 32 bytes
  and of one digit, base decimals of 0, 6 and 18, the largest size and price a message holds, the
  smallest price, the smallest and largest nonce and sub-account id, an expiry one nanosecond
  later, the last one there is, and another chain.
- The last two rows take the first nonces that give an r, and an s, whose first byte is zero, so a
  signature written without its leading zeros is seen.
- `contract_size` and `limit_price_signed` are the scaled numbers the hash covers. `struct_hash` is
  the order's `hashStruct`, and `digest` what the key signs.
