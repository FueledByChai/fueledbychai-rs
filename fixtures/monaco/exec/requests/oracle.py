"""Writes the golden requests beside it (FBC-7pvr) with Python's standard library only, so none of
their form and no signature comes from fbc-venue-monaco or a crate it uses. One value does: the
client id, CID below, is what fbc-core mints.

    python3 -I fixtures/monaco/exec/requests/oracle.py

The bodies are written out below as Monaco's OpenAPI document and its order-fields page describe
them. The signatures are made by fixtures/monaco/signing/oracle.py, which checks itself against
published vectors first, with the owner's session key that derived.tsv gives for START. The check
never runs this.
"""

import importlib.util
import os

HERE = os.path.dirname(os.path.abspath(__file__))
SIGNING = os.path.join(HERE, "..", "..", "signing", "oracle.py")

START = 1_790_000_000_123_456_789
ORIGIN = "https://staging.apimonaco.xyz"
BTC = "5f0e0000-0000-4000-8000-000000000001"
ETH = "5f0e0000-0000-4000-8000-000000000003"
ORDER = "0d0e0000-0000-4000-8000-000000000001"
# The first client id of namespace 7 minted at START, in fbc-core's 21-character form.
CID = "00SKtpk7pg2aj2IrCnsJ2"


def place(pair, side, price, quantity, flags, margin='"marginMode":"ISOLATED","leverage":"10"'):
    tif, post_only, reduce_only = flags
    return (
        "POST",
        "/api/v1/orders",
        f'{{"tradingPairId":"{pair}","orderType":"LIMIT","side":"{side}","price":"{price}",'
        f'"quantity":"{quantity}","tradingMode":"MARGIN",{margin},"timeInForce":"{tif}",'
        f'"postOnly":{post_only},"reduceOnly":{reduce_only},"clientOrderId":"{CID}",'
        f'"idempotencyKey":"{CID}"}}',
    )


# A request form a file. A reduce-only order states no leverage.
NO_LEVERAGE = '"marginMode":"ISOLATED"'
REQUESTS = {
    "place_post_only": place(BTC, "BUY", "62000.5", "0.0015", ("GTC", "true", "false")),
    "place_gtc": place(ETH, "SELL", "2500", "1.25", ("GTC", "false", "false")),
    "place_ioc": place(BTC, "BUY", "62000.51", "0.0015", ("IOC", "false", "false")),
    "place_reduce_only": place(
        BTC, "SELL", "61999.99", "0.0015", ("IOC", "false", "true"), NO_LEVERAGE
    ),
    "place_reduce_only_post_only": place(
        BTC, "SELL", "62001", "0.0015", ("GTC", "true", "true"), NO_LEVERAGE
    ),
    "place_cross": place(
        BTC, "BUY", "62000.5", "0.0015", ("GTC", "true", "false"),
        '"marginMode":"CROSS","leverage":"2.5"',
    ),
    "cancel": ("POST", "/api/v1/orders/cancel", f'{{"orderId":"{ORDER}"}}'),
    "dead_man": (
        "POST",
        "/api/v1/orders/cancel-all-after",
        f'{{"timeoutMs":30000,"tradingPairId":"{BTC}"}}',
    ),
    "query": ("GET", f"/api/v1/orders/{ORDER}", ""),
}


def main():
    spec = importlib.util.spec_from_file_location("signing_oracle", SIGNING)
    signing = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(signing)
    signing.check_published()
    keys = signing.rows("derived.tsv")
    key = next(r for r in keys if r["role"] == "owner" and r["started_ns"] == str(START))
    private, at = bytes.fromhex(key["private_key"]), key["timestamp_ms"]
    for name, (method, path, body) in REQUESTS.items():
        text = signing.request_text(method, path, at, body.encode())
        lines = [f"{method} {ORIGIN}{path}", "User-Agent: fbc-venue-monaco"]
        if body:
            lines.append("Content-Type: application/json")
        lines += [
            f"[redacted] X-Monaco-PublicKey: {key['public_key']}",
            f"X-Monaco-Timestamp: {at}",
            f"[redacted] X-Monaco-Signature: {signing.ed_sign(private, text).hex()}",
            "",
            body,
        ]
        with open(os.path.join(HERE, f"{name}.http"), "w", encoding="utf-8") as out:
            out.write("\n".join(lines))
    print(f"{len(REQUESTS)} requests written")


if __name__ == "__main__":
    main()
