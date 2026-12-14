"""Exercise an extracted native package in a fresh directory outside the checkout."""
import hashlib
import os
from pathlib import Path
import subprocess as sp
import sys
import tempfile

scripts = Path(__file__).resolve().parent
archive = Path(sys.argv[1]).resolve()
windows = os.name == "nt"
digest = hashlib.sha256(archive.read_bytes()).hexdigest()
print(f"{digest}  {archive.name}", flush=True)
if "--verify" in sys.argv:
    manifest = archive.with_name("SHA256SUMS").read_text(encoding="ascii").splitlines()
    if f"{digest}  {archive.name}" not in manifest:
        raise ValueError("SHA256SUMS mismatch")

with tempfile.TemporaryDirectory(prefix="offsetlens-test-") as tmp:
    if windows:
        dest = Path(tmp) / "offsetlens"
        sp.run(["pwsh", "-NoProfile", "-Command",
                "Expand-Archive -LiteralPath $env:PACKAGE -DestinationPath $env:DEST -ErrorAction Stop"],
               env={**os.environ, "PACKAGE": str(archive), "DEST": str(dest)}, check=True)
        binary = dest / "offsetlens.exe"
    else:
        sp.run(["tar", "-xzf", archive, "-C", tmp], check=True)
        dest = Path(tmp) / archive.name[:-7]
        binary = dest / "offsetlens"
    for name in ["LICENSE", "THIRD-PARTY.txt", "COPYRIGHT-library.html", "README.md", "docs/demo.gif"]:
        assert (dest / name).stat().st_size > 0, name
    version = sp.check_output([binary, "--version"], cwd=dest, encoding="utf-8").strip()
    assert version == "offsetlens " + archive.name.split("-")[1][1:], version
    report = sp.check_output([binary, "demo", "--text"], cwd=dest, encoding="utf-8")
    assert "orders/7 accounts for 100%" in report and "orders/7 is draining" in report
    print(version, "text demo passed", flush=True)
    test = "windows_terminal.py" if windows else "terminal_test.py"
    sp.run([sys.executable, scripts / test, binary], cwd=dest, check=True, timeout=60)
    if "--kafka" in sys.argv:
        sp.run([sys.executable, scripts / "kafka_test.py", binary], cwd=dest, check=True, timeout=300)
