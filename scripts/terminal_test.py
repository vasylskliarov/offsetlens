#!/usr/bin/env python3
"""Exercise the real binary in a PTY. Optionally record only its demo output."""
import codecs
import fcntl
import json
import os
import select
import socket
import struct
import subprocess
import sys
import termios
import time


def exercise(args, keys, size=(22, 88), status=0, record=None):
    master, slave = os.openpty()
    before = termios.tcgetattr(slave)
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", *size, 0, 0))

    lines = [dict(version=2, width=size[1], height=size[0], title="OffsetLens • orders/7")]
    start = time.monotonic()
    proc = subprocess.Popen([sys.argv[1], *args], stdin=slave, stdout=slave,
                            stderr=slave, start_new_session=True, env={**os.environ, "TERM": "xterm-256color"})
    output = ""
    decode = codecs.getincrementaldecoder("utf-8")()
    try:
        while True:
            elapsed = time.monotonic() - start
            if elapsed > 30:
                raise RuntimeError(("terminal test timeout", proc.poll(), output[-350:]))
            if keys and elapsed >= keys[0][0]:
                os.write(master, keys.pop(0)[1])
            if select.select([master], [], [], 0.02)[0]:
                chunk = os.read(master, 65536)
                if not chunk:
                    proc.wait(2)
                    break
                data = decode.decode(chunk)
                output += data
                lines.append([round(time.monotonic() - start, 5), "o", data])
            elif proc.poll() is not None:
                break
        assert proc.returncode == status, output[-500:]
        assert termios.tcgetattr(slave) == before, "terminal attributes changed"
        assert "\x1b[?1049h" in output and "\x1b[?1049l" in output, output[-500:]
        if record:
            with open(record, "w") as out:
                for line in lines:
                    print(json.dumps(line, ensure_ascii=False), file=out)
        return output
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        os.close(master)
        os.close(slave)


if len(sys.argv) == 3:
    capture = exercise(["demo"], [(5.2, b" "), (6.7, b"\x1b[C"), (7.6, b" "), (23.4, b"q")],
                       record=sys.argv[2])
    assert "AUSED" in capture and "END" in capture
    print("Recorded full demo in", sys.argv[2])
else:
    assert "Resize" in exercise(["demo"], [(0.5, b"q")], (7, 35))
    events = [(0.4, b" "), (0.5, b"\x1b[C"), (0.6, b"\x1b[A"), (0.7, b"r"), (0.9, b"q")]
    output = exercise(["demo"], events)
    assert "AUSED" in output and "PLAYING" in output
    with socket.socket() as closed:
        closed.bind(("127.0.0.1", 0))
        broker = f"127.0.0.1:{closed.getsockname()[1]}"
        failure = exercise(["live", "--group", "test", "--brokers", broker], [], status=1)
        assert "broker unavailable" in failure
    print("PTY size, controls and restoration on normal exit and broker failure passed")
