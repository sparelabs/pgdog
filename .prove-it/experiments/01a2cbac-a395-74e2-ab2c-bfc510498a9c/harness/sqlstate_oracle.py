#!/usr/bin/env python3
"""Terminal-SQLSTATE oracle.

Input: the bytes that a PostgreSQL client received after its request, and
whether the server then closed the connection. Output: one of
57P01 | 58000 | 08006 | XX000 | other | non_terminal | no_error.

Only the protocol fields decide (C = SQLSTATE; V, else S = severity). The
human-readable message is never consulted. CLI: hex bytes on stdin, optional
`--eof`, JSON on stdout.
"""
import json
import struct
import sys

TARGETS = ("57P01", "58000", "08006", "XX000")


def frames(data):
    pos = 0
    while pos + 5 <= len(data):
        size = struct.unpack_from("!I", data, pos + 1)[0]
        if size < 4 or pos + 1 + size > len(data):
            raise ValueError("truncated or malformed frame")
        yield chr(data[pos]), data[pos + 5:pos + 1 + size]
        pos += 1 + size
    if pos != len(data):
        raise ValueError("trailing bytes")


def fields(body):
    out = {}
    for part in body.split(b"\0"):
        if part:
            out.setdefault(chr(part[0]), part[1:].decode("utf-8", "replace"))
    return out


def classify(data, eof):
    last, ready_after = None, False
    for tag, body in frames(data):
        if tag == "E":
            last, ready_after = fields(body), False
        elif tag == "Z":
            ready_after = True
    if last is None:
        return {"class": "no_error", "sqlstate": None, "severity": None}
    code = last.get("C")
    severity = last.get("V") or last.get("S")
    terminal = severity in ("FATAL", "PANIC") or (eof and not ready_after)
    if not terminal:
        cls = "non_terminal"
    else:
        cls = code if code in TARGETS else "other"
    return {"class": cls, "sqlstate": code, "severity": severity}


if __name__ == "__main__":
    print(json.dumps(classify(bytes.fromhex(sys.stdin.read().strip()), "--eof" in sys.argv)))
