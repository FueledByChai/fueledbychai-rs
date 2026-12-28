"""The independent oracle behind fixtures/grvt/exec/requests (FBC-llua): Python's standard library
only, so nothing it computes comes from a crate fbc-venue-grvt uses, or from GRVT's SDK.

    python3 -I fixtures/grvt/exec/requests/oracle.py

It writes each frame GRVT's order entry sends, byte for byte, on the synthetic key and with the
EIP-712 signature of ../../signing/oracle.py, which it first has check itself against GRVT's
published vectors. The check never runs it.
"""

import hashlib
import importlib.util
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))

# What fbc-core mints first in the made-up namespace 7 at WALL.
CLIENT_ID = "9224360184359420471"
ORDER_ID = "0x0d0e00000000000000000000000000a1"
SUB_ACCOUNT = "1234567890123456"
WALL = 1790000000123456789
HOUR = 3600 * 10**9
NONCE = 305419896
REQUEST = 41


def signing():
    path = os.path.join(HERE, "..", "..", "signing", "oracle.py")
    spec = importlib.util.spec_from_file_location("signing_oracle", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.check_published()
    return module


ORACLE = signing()
PRIVATE = hashlib.sha256(ORACLE.KEY_PHRASE.encode()).digest()


def frame(method, params):
    return {"jsonrpc": "2.0", "method": method, "params": params, "id": REQUEST}


def create(time_in_force, post_only, reduce_only, buy, size, price):
    """BTC of fixtures/grvt/rest/: hash 0xfbc001, 8 base decimals."""
    signed = ORACLE.compute(
        {
            "chain_id": "325",
            "sub_account": SUB_ACCOUNT,
            "time_in_force": time_in_force,
            "post_only": json.dumps(post_only),
            "reduce_only": json.dumps(reduce_only),
            "asset_id": "0xfbc001",
            "base_decimals": "8",
            "size": size,
            "limit_price": price,
            "buy": json.dumps(buy),
            "nonce": str(NONCE),
            "expiration": str(WALL + HOUR),
        },
        PRIVATE,
    )
    leg = {
        "instrument": "BTC_USDT_Perp",
        "size": size,
        "limit_price": price,
        "is_buying_asset": buy,
    }
    signature = {
        "signer": ORACLE.address(PRIVATE),
        "r": signed["r"],
        "s": signed["s"],
        "v": int(signed["v"]),
        "expiration": str(WALL + HOUR),
        "nonce": NONCE,
    }
    order = {
        "sub_account_id": SUB_ACCOUNT,
        "is_market": False,
        "time_in_force": time_in_force,
        "post_only": post_only,
        "reduce_only": reduce_only,
        "legs": [leg],
        "signature": signature,
        "metadata": {"client_order_id": CLIENT_ID},
    }
    return frame("v1/create_order", {"order": order})


def about(method, **params):
    return frame(method, {"sub_account_id": SUB_ACCOUNT, **params})


GTT, IOC = "GOOD_TILL_TIME", "IMMEDIATE_OR_CANCEL"
FRAMES = {
    "place_post_only": create(GTT, True, False, True, "0.25", "62000.4"),
    "place_good_till_time": create(GTT, False, False, True, "0.25", "62000.4"),
    "place_ioc": create(IOC, False, False, True, "0.25", "62000.4"),
    "place_reduce_only": create(GTT, True, True, False, "3", "63100"),
    "place_reduce_only_ioc": create(IOC, False, True, False, "0.002", "61000"),
    "cancel": about("v1/cancel_order", order_id=ORDER_ID),
    "cancel_by_client": about(
        "v1/cancel_order", client_order_id=CLIENT_ID, time_to_live_ms="5000"
    ),
    "dead_man": about("v1/cancel_on_disconnect", countdown_time="30000"),
    "query": about("v1/order", order_id=ORDER_ID),
    "query_by_client": about("v1/order", client_order_id=CLIENT_ID),
}

if __name__ == "__main__":
    for name, content in FRAMES.items():
        with open(os.path.join(HERE, name + ".json"), "w", encoding="utf-8") as out:
            out.write(json.dumps(content, separators=(",", ":")))
    print(f"published vectors agree; {len(FRAMES)} frames written")
