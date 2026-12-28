"""The independent oracle behind fixtures/grvt/signing (FBC-z0mi): Python's standard library only,
so nothing it computes comes from a crate fbc-venue-grvt uses, or from GRVT's SDK.

    python3 -I fixtures/grvt/signing/oracle.py

It first checks itself against GRVT's own published vectors (published.tsv), then writes
orders.tsv: orders on a synthetic key, each with its scaled numbers, hashes and signature. The check
never runs it. It follows EIP-712 (https://eips.ethereum.org/EIPS/eip-712), EIP-55 for the signer's
address, SEC 1 for ECDSA, RFC 6979 for its nonce, and the Keccak reference for Keccak-256. Its
arithmetic is not constant-time: it is for made-up keys only.
"""

import hashlib
import hmac
import os
from fractions import Fraction

HERE = os.path.dirname(os.path.abspath(__file__))

# Its number is the first whose address has a letter on each side of EIP-55's bound, 7 and 8.
KEY_PHRASE = "fueledbychai-rs FBC-z0mi synthetic GRVT signing key 2, belonging to no account"

# The typed data. No page of GRVT's gives it; README.md cites the SDK file that does.
DOMAIN = [("name", "string"), ("version", "string"), ("chainId", "uint256")]
ORDER = [
    ("subAccountID", "uint64"),
    ("isMarket", "bool"),
    ("timeInForce", "uint8"),
    ("postOnly", "bool"),
    ("reduceOnly", "bool"),
    ("legs", "OrderLeg[]"),
    ("nonce", "uint32"),
    ("expiration", "int64"),
]
ORDER_LEG = [
    ("assetID", "uint256"),
    ("contractSize", "uint64"),
    ("limitPrice", "uint64"),
    ("isBuyingContract", "bool"),
]
TYPES = {"EIP712Domain": DOMAIN, "Order": ORDER, "OrderLeg": ORDER_LEG}
TIME_IN_FORCE = {"GOOD_TILL_TIME": 1, "IMMEDIATE_OR_CANCEL": 3}

INPUTS = [
    "name", "chain_id", "sub_account", "time_in_force", "post_only", "reduce_only", "asset_id",
    "base_decimals", "size", "limit_price", "buy", "nonce", "expiration",
]
OUTPUTS = [
    "contract_size", "limit_price_signed", "domain", "struct_hash", "digest", "r", "s", "v",
]


# Keccak-256, as Ethereum uses it (its padding is not SHA-3's).

MASK = 2**64 - 1


def rotate(lane, by):
    return (lane << by | lane >> (64 - by)) & MASK if by else lane


def keccak_constants():
    """Each round's iota constant, from the reference's shift register, and rho's rotations."""
    rounds, register = [], 1
    for _ in range(24):
        constant = 0
        for j in range(7):
            if register & 1:
                constant |= 1 << (2**j - 1)
            register <<= 1
            if register & 0x100:
                register ^= 0x171
        rounds.append(constant)
    shifts, x, y = {(0, 0): 0}, 1, 0
    for t in range(24):
        shifts[x, y] = (t + 1) * (t + 2) // 2 % 64
        x, y = y, (2 * x + 3 * y) % 5
    return rounds, shifts


ROUNDS, SHIFTS = keccak_constants()


def keccak_f(a):
    for constant in ROUNDS:
        c = [a[x, 0] ^ a[x, 1] ^ a[x, 2] ^ a[x, 3] ^ a[x, 4] for x in range(5)]
        d = [c[(x - 1) % 5] ^ rotate(c[(x + 1) % 5], 1) for x in range(5)]
        b = {(y, (2 * x + 3 * y) % 5): rotate(a[x, y] ^ d[x], SHIFTS[x, y]) for x, y in a}
        a = {(x, y): b[x, y] ^ (~b[(x + 1) % 5, y] & b[(x + 2) % 5, y]) & MASK for x, y in b}
        a[0, 0] ^= constant
    return a


def keccak256(data):
    rate = 136
    padded = bytearray(data) + bytearray(rate - len(data) % rate)
    padded[len(data)] ^= 0x01
    padded[-1] ^= 0x80
    a = {(x, y): 0 for x in range(5) for y in range(5)}
    for block in range(0, len(padded), rate):
        for i in range(rate // 8):
            at = block + 8 * i
            a[i % 5, i // 5] ^= int.from_bytes(padded[at : at + 8], "little")
        a = keccak_f(a)
    return b"".join(a[i, 0].to_bytes(8, "little") for i in range(4))


# EIP-712.


def encode_type(name):
    """encodeType: the struct, then every struct it refers to, by name."""
    seen, left = set(), [name]
    while left:
        struct = left.pop()
        if struct not in seen:
            seen.add(struct)
            left += [t.replace("[]", "") for _, t in TYPES[struct] if t.replace("[]", "") in TYPES]
    order = [name] + sorted(seen - {name})
    member = lambda struct: ",".join(f"{t} {n}" for n, t in TYPES[struct])
    return "".join(f"{struct}({member(struct)})" for struct in order)


def encode_value(kind, value):
    if kind.endswith("[]"):
        return keccak256(b"".join(encode_value(kind[:-2], item) for item in value))
    if kind in TYPES:
        return hash_struct(kind, value)
    if kind == "string":
        return keccak256(value.encode())
    if kind == "bool":
        assert value in (True, False)
        return int(value).to_bytes(32, "big")
    signed = kind.startswith("int")
    bits = int(kind.replace("uint", "").replace("int", ""))
    low, high = (-(2 ** (bits - 1)), 2 ** (bits - 1)) if signed else (0, 2**bits)
    assert low <= value < high, (kind, value)
    return value.to_bytes(32, "big", signed=signed)


def hash_struct(name, value):
    assert set(value) == {n for n, _ in TYPES[name]}, name
    encoded = [encode_value(kind, value[member]) for member, kind in TYPES[name]]
    return keccak256(keccak256(encode_type(name).encode()) + b"".join(encoded))


# secp256k1.

P = 2**256 - 2**32 - 977
N = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141
G = (
    0x79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798,
    0x483ADA7726A3C4655DA4FBFC0E1108A8FD17B448A68554199C47D08FFB10D4B8,
)


def add(a, b):
    if a is None or b is None:
        return a or b
    if a[0] == b[0] and (a[1] + b[1]) % P == 0:
        return None
    if a == b:
        slope = 3 * a[0] * a[0] * pow(2 * a[1], P - 2, P) % P
    else:
        slope = (b[1] - a[1]) * pow(b[0] - a[0], P - 2, P) % P
    x = (slope * slope - a[0] - b[0]) % P
    return (x, (slope * (a[0] - x) - a[1]) % P)


def multiply(scalar, point):
    out = None
    while scalar:
        if scalar & 1:
            out = add(out, point)
        point = add(point, point)
        scalar >>= 1
    return out


def address(private):
    """The key's address in EIP-55's mixed case."""
    x, y = multiply(int.from_bytes(private, "big"), G)
    digits = keccak256(x.to_bytes(32, "big") + y.to_bytes(32, "big"))[12:].hex()
    case = keccak256(digits.encode()).hex()
    return "0x" + "".join(d.upper() if int(c, 16) >= 8 else d for d, c in zip(digits, case))


def rfc6979(private, digest):
    """Section 3.2's first k, with HMAC-SHA-256."""
    seed = private + (int.from_bytes(digest, "big") % N).to_bytes(32, "big")
    mac = lambda key, data: hmac.new(key, data, hashlib.sha256).digest()
    k, v = bytes(32), b"\x01" * 32
    for byte in (b"\x00", b"\x01"):
        k = mac(k, v + byte + seed)
        v = mac(k, v)
    v = mac(k, v)
    nonce = int.from_bytes(v, "big")
    assert 0 < nonce < N
    return nonce


def sign(private, digest):
    """r, s and v: s in the lower half of the order, as Ethereum wants, and v 27 or 28."""
    k = rfc6979(private, digest)
    x, y = multiply(k, G)
    assert x < N
    s = pow(k, N - 2, N) * (int.from_bytes(digest, "big") + x * int.from_bytes(private, "big")) % N
    odd = y & 1
    if s > N // 2:
        s, odd = N - s, odd ^ 1
    return "0x%064x" % x, "0x%064x" % s, str(27 + odd)


# The files.


def scaled(text, decimals):
    value = Fraction(text) * 10 ** int(decimals)
    assert value.denominator == 1, text
    return int(value)


def compute(row, private):
    """A row's outputs from its inputs."""
    flag = {"true": True, "false": False}
    size, price = scaled(row["size"], row["base_decimals"]), scaled(row["limit_price"], 9)
    domain = {"name": "GRVT Exchange", "version": "0", "chainId": int(row["chain_id"])}
    leg = {
        "assetID": int(row["asset_id"], 16),
        "contractSize": size,
        "limitPrice": price,
        "isBuyingContract": flag[row["buy"]],
    }
    order = {
        "subAccountID": int(row["sub_account"]),
        "isMarket": False,
        "timeInForce": TIME_IN_FORCE[row["time_in_force"]],
        "postOnly": flag[row["post_only"]],
        "reduceOnly": flag[row["reduce_only"]],
        "legs": [leg],
        "nonce": int(row["nonce"]),
        "expiration": int(row["expiration"]),
    }
    separator, struct = hash_struct("EIP712Domain", domain), hash_struct("Order", order)
    digest = keccak256(b"\x19\x01" + separator + struct)
    hashes = [separator.hex(), struct.hex(), digest.hex()]
    cells = [str(size), str(price), *hashes, *sign(private, digest)]
    return dict(zip(OUTPUTS, cells))


def rows(name):
    with open(os.path.join(HERE, name), encoding="utf-8") as file:
        lines = [line.rstrip("\n").split("\t") for line in file if not line.startswith("#")]
    return [dict(zip(lines[0], line)) for line in lines[1:]]


def check_published():
    published = rows("published.tsv")
    assert len(published) == 4
    for row in published:
        private = bytes.fromhex(row["private_key"])
        for column, value in {**compute(row, private), "address": address(private)}.items():
            # GRVT prints the hashes and the address in one of its two files only.
            assert row.get(column, "-") in ("-", value), (row["name"], column)


def orders():
    """The synthetic orders: one plain order, then each with one thing or more changed."""
    base = {
        "chain_id": "325",
        "sub_account": "1234567890123456",
        "time_in_force": "GOOD_TILL_TIME",
        "post_only": "true",
        "reduce_only": "false",
        "asset_id": "0xfbc001",
        "base_decimals": "9",
        "size": "0.25",
        "limit_price": "40123.5",
        "buy": "true",
        "nonce": "305419896",
        "expiration": "1790000000123456789",
    }
    changes = [
        ("a post-only buy", {}),
        ("a post-only sell", {"buy": "false"}),
        ("good till time, not post-only", {"post_only": "false"}),
        ("an IOC buy", {"time_in_force": "IMMEDIATE_OR_CANCEL", "post_only": "false"}),
        (
            "a reduce-only IOC sell",
            {
                "time_in_force": "IMMEDIATE_OR_CANCEL",
                "post_only": "false",
                "reduce_only": "true",
                "buy": "false",
            },
        ),
        ("a reduce-only post-only sell", {"reduce_only": "true", "buy": "false"}),
        ("a 32-byte hash", {"asset_id": "0xFBC0" + "0123456789abcdef" * 3 + "0123456789ab"}),
        ("a hash of one digit", {"asset_id": "0x7"}),
        ("base decimals 0", {"base_decimals": "0", "size": "250"}),
        ("base decimals 6", {"base_decimals": "6", "size": "0.000001"}),
        ("base decimals 18", {"base_decimals": "18", "size": "1.000000000000000001"}),
        ("the largest size", {"base_decimals": "0", "size": str(2**64 - 1)}),
        ("the smallest price", {"limit_price": "0.000000001"}),
        ("the largest price", {"limit_price": "18446744073.709551615"}),
        ("nonce 0", {"nonce": "0"}),
        ("the largest nonce", {"nonce": str(2**32 - 1)}),
        ("sub-account 1", {"sub_account": "1"}),
        ("the largest sub-account", {"sub_account": str(2**64 - 1)}),
        ("an expiry one nanosecond later", {"expiration": "1790000000123456790"}),
        ("the last expiry", {"expiration": str(2**63 - 1)}),
        ("another chain", {"chain_id": "326"}),
    ]
    return [{"name": name, **base, **change} for name, change in changes]


def with_a_zero_byte(row, private, part):
    """`row` under the first nonce from 1 whose signature's `part` starts with a zero byte."""
    nonce = 1
    while True:
        tried = {**row, "name": f"{part} starts with a zero byte", "nonce": str(nonce)}
        out = compute(tried, private)
        if out[part].startswith("0x00"):
            return tried
        nonce += 1


def write():
    private = hashlib.sha256(KEY_PHRASE.encode()).digest()
    synthetic = orders()
    synthetic += [with_a_zero_byte(synthetic[0], private, part) for part in ("r", "s")]
    lines = [
        "# Written by oracle.py; see README.md. Every value is synthetic.",
        f"# key_phrase: {KEY_PHRASE}",
        f"# private_key: {private.hex()}",
        f"# address: {address(private)}",
        "\t".join(INPUTS + OUTPUTS),
    ]
    for row in synthetic:
        row = {**row, **compute(row, private)}
        lines.append("\t".join(row[column] for column in INPUTS + OUTPUTS))
    with open(os.path.join(HERE, "orders.tsv"), "w", encoding="utf-8") as out:
        out.write("\n".join(lines) + "\n")
    return len(synthetic)


if __name__ == "__main__":
    check_published()
    print(f"published vectors agree; {write()} orders written to orders.tsv")
