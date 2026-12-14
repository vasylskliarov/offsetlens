#!/usr/bin/env python3
"""Package the native release binary and the license notices for its target."""
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import zipfile


def read(*cmd):
    return subprocess.check_output(cmd, encoding="utf-8").strip()


host = read("rustc", "--print", "host-tuple")
meta = json.loads(read("cargo", "metadata", "--locked", "--format-version", "1",
                       "--filter-platform", host))
packages = sorted(meta["packages"], key=lambda p: p["name"])
root = next(p for p in packages if p["name"] == "offsetlens")
windows = "windows" in host
target = Path(meta["target_directory"])
# The Windows job builds for an explicit target so CRT flags stay off host tools.
binary = (target / host / "release/offsetlens.exe" if windows else target / "release/offsetlens")
version = root["version"]
assert read(binary, "--version") == f"offsetlens {version}"
name = f"offsetlens-v{version}-{host}"
archive = target / (name + (".zip" if windows else ".tar.gz"))
notices = []
for package in packages:
    if package == root:
        continue
    folder = Path(package["manifest_path"]).parent
    files = [p for p in folder.iterdir() if p.name.lower().startswith(("license", "notice"))]
    if (folder / "LICENSES").is_dir():
        files.extend((folder / "LICENSES").iterdir())
    files = [p for p in files if p.is_file()]
    if not files:
        raise ValueError(f"Review license files for {package['name']}")
    notices.append(f"{package['name']} {package['version']} • {package['license']}")
    for file in sorted(files):
        notices.extend([file.name, file.read_text(encoding="utf-8").strip()])

with tempfile.TemporaryDirectory() as tmp:
    third_party = Path(tmp) / "THIRD-PARTY.txt"
    third_party.write_text("\n\n".join(notices) + "\n", encoding="utf-8")
    rust = Path(read("rustc", "--print", "sysroot")) / "share/doc/rust/COPYRIGHT-library.html"
    files = [binary, Path("LICENSE"), third_party, rust, Path("README.md"), Path("CONTRIBUTING.md"),
             Path("SECURITY.md"), Path("CHANGELOG.md"), Path("docs/architecture.md"),
             Path("docs/reproduce.md"), Path("docs/demo.gif"), Path("docs/demo.cast")]
    entries = {file: file.as_posix() if file.parent == Path("docs") else file.name for file in files}
    if windows:
        # Expand-Archive creates the destination directory itself.
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as output:
            for file, relative in entries.items():
                output.write(file, relative)
    else:
        with tarfile.open(archive, "w:gz") as tar:
            for file, relative in entries.items():
                info = tar.gettarinfo(str(file), arcname=f"{name}/{relative}")
                info.uid = info.gid = info.mtime = 0
                info.uname = info.gname = ""
                info.mode = 0o755 if file == binary else 0o644
                with file.open("rb") as src:
                    tar.addfile(info, src)
print(archive)
