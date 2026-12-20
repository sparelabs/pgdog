#!/usr/bin/env python3
"""Seeded in-process fake PostgreSQL backend for the abandoned-WAL invariant test.

Speaks just enough of the v3 wire protocol for PgDog to open a replication
connection, run a simple query (CREATE_REPLICATION_SLOT), and start a
`COPY ... BOTH` stream (answers 'W' CopyBothResponse, then goes silent,
like an abandoned/terminated walsender). Logs every byte received after
the CopyBothResponse so the Rust test can assert that NO protocol
recovery command was sent on the dirty WAL stream.

Usage: fake_backend.py <port_file> <evidence_dir> <seed>
Writes <port_file> with the bound port, then serves connections until
stdin closes or SIGTERM.
"""
import json
import os
import socket
import struct
import sys
import threading
import time

port_file, evidence_dir, seed = sys.argv[1], sys.argv[2], sys.argv[3]
os.makedirs(evidence_dir, exist_ok=True)

# Per-connection log of simple-query SQL seen after the CopyBoth response.
lock = threading.Lock()
post_stream_traffic = []  # list of {conn, sql} records
stream_open = [False]


def msg(code, payload=b""):
    return code + struct.pack("!i", len(payload) + 4) + payload


def cstr(s):
    return s.encode() + b"\x00"


def rfq(state=b"I"):
    return msg(b"Z", state)


def handle(conn, addr):
    conn.settimeout(30)
    try:
        conn.settimeout(10)
        # startup packet
        data = b""
        while len(data) < 4:
            chunk = conn.recv(4 - len(data))
            if not chunk:
                return
            data += chunk
        (length,) = struct.unpack("!i", data)
        rest = b""
        while len(rest) < length - 4:
            chunk = conn.recv(length - 4 - len(rest))
            if not chunk:
                return
            rest += chunk
        # AuthenticationOk
        conn.sendall(msg(b"R", struct.pack("!i", 0)))
        # ParameterStatus server_version + client_encoding
        conn.sendall(msg(b"S", cstr("server_version") + cstr("15.0")))
        conn.sendall(msg(b"S", cstr("client_encoding") + cstr("UTF8")))
        # BackendKeyData
        conn.sendall(msg(b"K", struct.pack("!ii", 1234, 5678)))
        # ReadyForQuery
        conn.sendall(rfq())

        conn.settimeout(30)
        buf = b""
        while True:
            chunk = conn.recv(65536)
            if not chunk:
                break
            buf += chunk
            while len(buf) >= 5:
                code = buf[0:1]
                (length,) = struct.unpack("!i", buf[1:5])
                if len(buf) < length + 1:
                    break
                body = buf[5:length + 1]
                buf = buf[length + 1:]
                if code == b"Q":
                    sql = body[:-1].decode("utf-8", "replace")
                    up = sql.upper()
                    with lock:
                        if stream_open[0]:
                            post_stream_traffic.append({"conn": id(conn), "sql": sql})
                        open_evidence()
                    if "BOTH" in up and "COPY" in up:
                        # CopyBothResponse 'W' with empty payload, then silence.
                        conn.sendall(msg(b"W", b""))
                        with lock:
                            stream_open[0] = True
                        open_evidence()
                    elif up.startswith("CREATE_REPLICATION_SLOT") or \
                         up.startswith("START_REPLICATION"):
                        conn.sendall(msg(b"C", cstr("SELECT " + str(len(sql)))))
                        conn.sendall(rfq())
                    else:
                        # Generic simple-query success; record recovery probes.
                        with lock:
                            post_stream_traffic.append({"conn": id(conn), "sql": sql})
                        conn.sendall(msg(b"C", cstr("SELECT 1")))
                        conn.sendall(rfq())
                elif code == b"X":
                    break
                elif code == b"d":
                    pass  # standby feedback; ignore
    except (socket.timeout, ConnectionResetError, BrokenPipeError, OSError):
        pass
    finally:
        try:
            conn.close()
        except OSError:
            pass


def open_evidence():
    with lock:
        rec = {"post_stream_traffic": post_stream_traffic, "ts": time.time()}
        with open(os.path.join(evidence_dir, "traffic.json"), "w") as f:
            json.dump(rec, f)


def main():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", 0))
    s.listen(16)
    with open(port_file, "w") as f:
        f.write(str(s.getsockname()[1]))
    open_evidence()
    s.settimeout(1.0)
    stop = False

    import signal

    def on_sig(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, on_sig)
    signal.signal(signal.SIGINT, on_sig)

    threads = []

    def accept_loop():
        while not stop:
            try:
                conn, addr = s.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            t = threading.Thread(target=handle, args=(conn, addr), daemon=True)
            t.start()
            threads.append(t)

    accept_loop()
    open_evidence()


if __name__ == "__main__":
    main()
