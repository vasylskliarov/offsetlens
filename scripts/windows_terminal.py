"""Run the native Windows executable interactively in a ConPTY (CI only)."""
from pathlib import Path
import re
import select
import sys
import time

from winpty import PtyProcess

binary = str(Path(sys.argv[1]).resolve())


def demo(size, actions):
    terminal = PtyProcess.spawn([binary, "demo"], dimensions=size)
    try:
        for key, expected in actions:
            if key:
                terminal.write(key)
            deadline = time.monotonic() + 10
            output = ""
            while expected not in output:
                if time.monotonic() > deadline or not terminal.isalive():
                    raise AssertionError(f"Missing {expected!r} in {output[-1200:]!r}")
                if select.select([terminal.fileobj], [], [], 0.1)[0]:
                    output += terminal.read(65536)
                    output = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", output)
        terminal.write("q")
        deadline = time.monotonic() + 5
        while terminal.isalive() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert terminal.exitstatus == 0, terminal.exitstatus
    finally:
        terminal.close(force=True)


demo((8, 42), [("", "Resize")])
# A repaint can reuse the leading P in PLAYING and PAUSED.
demo((25, 100), [("", "orders/7"), (" ", "AUSED"), ("r", "LAYING"), ("", "100%")])
print("Windows interactive demo, resize prompt, pause, restart, growth and quit passed")
