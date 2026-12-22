"""Writes the golden requests beside it (FBC-rpu3) with Python's standard library only, in the form
the suite's signing_golden check documents (decision 0189).

    python3 -I fixtures/monaco/conformance/signing_golden/oracle.py

The requests are those of fixtures/monaco/exec/requests/oracle.py, which says where their form comes
from, signed at the instant AT. The session's public key and the signature are what the journal
blanks, so a golden holds their place and length alone; signatures are held to their bytes by
fixtures/monaco/exec/requests/, in tests/exec_encode.rs. The check never runs this.
"""

import importlib.util
import os

HERE = os.path.dirname(os.path.abspath(__file__))
MONACO = os.path.join(HERE, "..", "..")

# The instant every golden is signed at.
AT = 1_790_000_000_123_456_789 // 10**6
GOLDENS = {
    "place": "place_post_only",
    "place-reduce-only": "place_reduce_only",
    "cancel": "cancel",
    "query": "query",
    "dead-man": "dead_man",
}


def load(*path):
    spec = importlib.util.spec_from_file_location("oracle", os.path.join(MONACO, *path))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    requests = load("exec", "requests", "oracle.py")
    # A public key and a signature, in lowercase hex.
    blank_key, blank_signature = "2" * 64, "2" * 128
    for name, request in GOLDENS.items():
        method, path, body = requests.REQUESTS[request]
        lines = [f"{method} {requests.ORIGIN}{path}", "User-Agent: fbc-venue-monaco"]
        if body:
            lines.append("Content-Type: application/json")
        lines += [
            f"[redacted] X-Monaco-PublicKey: {blank_key}",
            f"X-Monaco-Timestamp: {AT}",
            f"[redacted] X-Monaco-Signature: {blank_signature}",
            "",
            body,
        ]
        with open(os.path.join(HERE, f"{name}.golden"), "w", encoding="utf-8") as out:
            out.write("\n".join(lines))
    print(f"{len(GOLDENS)} goldens written")


if __name__ == "__main__":
    main()
