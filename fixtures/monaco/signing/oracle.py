"""The independent oracle behind fixtures/monaco/signing (FBC-z72t): Python's standard library
only, so nothing it computes comes from a crate fbc-venue-monaco uses.

    python3 -I fixtures/monaco/signing/oracle.py

It first checks itself against the published vectors beside it: RFC 8032 section 7.1's ed25519
(ed25519.tsv), Monaco's worked example (request.tsv), web3.js's documented address and message
hash (eip191.tsv) and EIP-55's addresses (eip55.tsv). Then it writes derived.tsv: the synthetic
wallet key's address, and what decision 0184's derivation gives for the synthetic seed. It never
runs in the check. The ed25519 arithmetic follows RFC 8032 section 6's illustration: not
constant-time, for made-up keys only.
"""

import hashlib
import hmac
import os

HERE = os.path.dirname(os.path.abspath(__file__))

SEED_PHRASE = "fueledbychai-rs FBC-z72t synthetic Monaco session seed, belonging to no account"
WALLET_PHRASE = (
    "fueledbychai-rs FBC-z72t synthetic Monaco agent wallet key, belonging to no account"
)

# Decision 0184 item 2 as src/sign/session.rs fixes it: this label's bytes, one byte for which
# key (1 the agent's own, 2 the one acting for the owner), and the instant in nanoseconds since
# the Unix epoch as a signed 64-bit big-endian integer.
LABEL = b"fbc-venue-monaco session key v1"
ROLES = {"agent": 1, "owner": 2}
# The sign-ins of tests/auth.rs, each instant apart by one nanosecond, then seconds, and the
# ends of what the instant can be.
START = 1_790_000_000_123_456_789
STARTS = [START, START + 1, START + 5 * 10**9, START + 10 * 10**9, 0, -1, 2**63 - 1]


# Ed25519.

P = 2**255 - 19
Q = 2**252 + 27742317777372353535851937790883648493
D = -121665 * pow(121666, P - 2, P) % P


def sha512_int(*parts):
    return int.from_bytes(hashlib.sha512(b"".join(parts)).digest(), "little") % Q


def ed_add(a, b):
    """The sum of two points in extended coordinates (x/z, y/z, z, xy/z)."""
    k = (a[1] - a[0]) * (b[1] - b[0]) % P
    m = (a[1] + a[0]) * (b[1] + b[0]) % P
    n = 2 * a[3] * b[3] * D % P
    o = 2 * a[2] * b[2] % P
    e, f, g, h = m - k, o - n, o + n, m + k
    return (e * f % P, g * h % P, f * g % P, e * h % P)


def ed_mul(scalar, point):
    out = (0, 1, 1, 0)
    while scalar:
        if scalar & 1:
            out = ed_add(out, point)
        point = ed_add(point, point)
        scalar >>= 1
    return out


def ed_base():
    y = 4 * pow(5, P - 2, P) % P
    x2 = (y * y - 1) * pow(D * y * y + 1, P - 2, P) % P
    x = pow(x2, (P + 3) // 8, P)
    if (x * x - x2) % P:
        x = x * pow(2, (P - 1) // 4, P) % P
    if x & 1:
        x = P - x
    return (x, y, 1, x * y % P)


BASE = ed_base()


def ed_bytes(point):
    inverse = pow(point[2], P - 2, P)
    x, y = point[0] * inverse % P, point[1] * inverse % P
    return (y | (x & 1) << 255).to_bytes(32, "little")


def ed_expand(private):
    digest = hashlib.sha512(private).digest()
    scalar = int.from_bytes(digest[:32], "little") & ((1 << 254) - 8) | (1 << 254)
    return scalar, digest[32:]


def ed_public(private):
    return ed_bytes(ed_mul(ed_expand(private)[0], BASE))


def ed_sign(private, message):
    scalar, prefix = ed_expand(private)
    public = ed_bytes(ed_mul(scalar, BASE))
    r = sha512_int(prefix, message)
    point = ed_bytes(ed_mul(r, BASE))
    s = (r + sha512_int(point, public, message) * scalar) % Q
    return point + s.to_bytes(32, "little")


# Keccak-256, as Ethereum uses it (its padding is not SHA-3's).


def keccak256(data):
    mask = 2**64 - 1

    def rotate(value, by):
        by %= 64
        return (value << by | value >> (64 - by)) & mask

    lanes = [[0] * 5 for _ in range(5)]
    padded = bytearray(data) + b"\x01" + bytes(-(len(data) + 1) % 136)
    padded[-1] |= 0x80
    for block in range(0, len(padded), 136):
        for i in range(17):
            at = block + 8 * i
            lanes[i % 5][i // 5] ^= int.from_bytes(padded[at : at + 8], "little")
        lfsr = 1
        for _ in range(24):
            c = [a ^ b ^ c ^ d ^ e for a, b, c, d, e in lanes]
            d = [c[(x + 4) % 5] ^ rotate(c[(x + 1) % 5], 1) for x in range(5)]
            lanes = [[lanes[x][y] ^ d[x] for y in range(5)] for x in range(5)]
            x, y, current = 1, 0, lanes[1][0]
            for t in range(24):
                x, y = y, (2 * x + 3 * y) % 5
                current, lanes[x][y] = lanes[x][y], rotate(current, (t + 1) * (t + 2) // 2)
            for y in range(5):
                row = [lanes[x][y] for x in range(5)]
                for x in range(5):
                    lanes[x][y] = row[x] ^ (~row[(x + 1) % 5] & row[(x + 2) % 5])
            for j in range(7):
                lfsr = (lfsr << 1 ^ (lfsr >> 7) * 0x71) % 256
                if lfsr & 2:
                    lanes[0][0] ^= 1 << ((1 << j) - 1)
    return b"".join(lanes[i % 5][i // 5].to_bytes(8, "little") for i in range(4))


# Ethereum addresses.

SECP_P = 2**256 - 2**32 - 977
SECP_G = (
    0x79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798,
    0x483ADA7726A3C4655DA4FBFC0E1108A8FD17B448A68554199C47D08FFB10D4B8,
)


def secp_add(a, b):
    if a is None:
        return b
    if a == b:
        slope = 3 * a[0] * a[0] * pow(2 * a[1], SECP_P - 2, SECP_P)
    else:
        slope = (b[1] - a[1]) * pow(b[0] - a[0], SECP_P - 2, SECP_P)
    x = (slope * slope - a[0] - b[0]) % SECP_P
    return (x, (slope * (a[0] - x) - a[1]) % SECP_P)


def address(private):
    """The EIP-55 address of a secp256k1 key: keccak-256 of its public point, the last 20 bytes."""
    scalar, point, out = int.from_bytes(private, "big"), SECP_G, None
    while scalar:
        if scalar & 1:
            out = secp_add(out, point)
        point = secp_add(point, point)
        scalar >>= 1
    return eip55(keccak256(out[0].to_bytes(32, "big") + out[1].to_bytes(32, "big"))[12:])


def eip55(raw):
    digits = raw.hex()
    case = keccak256(digits.encode()).hex()
    return "0x" + "".join(c.upper() if int(h, 16) > 7 else c for c, h in zip(digits, case))


# The files.


def rows(name):
    with open(os.path.join(HERE, name), encoding="utf-8") as file:
        lines = [line.rstrip("\n").split("\t") for line in file if not line.startswith("#")]
    return [dict(zip(lines[0], line)) for line in lines[1:]]


def request_text(method, path, timestamp_ms, body):
    return f"{method}\n{path}\n{timestamp_ms}\n{hashlib.sha256(body).hexdigest()}".encode()


def check_published():
    for row in rows("ed25519.tsv"):
        private, message = bytes.fromhex(row["private_key"]), bytes.fromhex(row["message_hex"])
        assert ed_public(private).hex() == row["public_key"], row["name"]
        assert ed_sign(private, message).hex() == row["signature"], row["name"]
    for row in rows("request.tsv"):
        private, body = bytes.fromhex(row["private_key"]), row["body"].encode()
        assert hashlib.sha256(body).hexdigest() == row["body_sha256"], row["name"]
        text = request_text(row["method"], row["path"], row["timestamp_ms"], body)
        assert ed_sign(private, text).hex() == row["signature"], row["name"]
    for row in rows("eip191.tsv"):
        message = row["message"].encode()
        prefixed = b"\x19Ethereum Signed Message:\n" + str(len(message)).encode() + message
        assert "0x" + keccak256(prefixed).hex() == row["message_hash"], row["name"]
        assert address(bytes.fromhex(row["private_key"][2:])) == row["address"], row["name"]
    for row in rows("eip55.tsv"):
        assert eip55(bytes.fromhex(row["address"][2:])) == row["address"], row["name"]


def derived():
    seed = hashlib.sha256(SEED_PHRASE.encode()).digest()
    wallet = hashlib.sha256(WALLET_PHRASE.encode()).digest()
    lines = [
        "# Written by oracle.py; see README.md. Every value is synthetic.",
        f"# seed_phrase: {SEED_PHRASE}",
        f"# seed: {seed.hex()}",
        f"# wallet_phrase: {WALLET_PHRASE}",
        f"# wallet_key: 0x{wallet.hex()}",
        f"# wallet_address: {address(wallet)}",
        "role\tstarted_ns\tprivate_key\tpublic_key\ttimestamp_ms\tws_auth_signature\tget_path"
        "\tget_signature",
    ]
    path = "/api/v1/accounts/balances?pageSize=20"
    for started in STARTS:
        for role, byte in ROLES.items():
            message = LABEL + bytes([byte]) + started.to_bytes(8, "big", signed=True)
            private = hmac.new(seed, message, hashlib.sha256).digest()
            public = ed_public(private).hex()
            ms = started // 10**6
            ws = ed_sign(private, f"WS-AUTH\n{public}\n{ms}".encode()).hex()
            get = ed_sign(private, request_text("GET", path, ms, b"")).hex()
            cells = [role, str(started), private.hex(), public, str(ms), ws, path, get]
            lines.append("\t".join(cells))
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    check_published()
    with open(os.path.join(HERE, "derived.tsv"), "w", encoding="utf-8") as out:
        out.write(derived())
    print("published vectors agree; derived.tsv written")
