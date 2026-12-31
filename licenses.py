#!/usr/bin/env python3
"""Writes the licences of all Rust packages in the program to ui/public/licenses-server.txt.
To be run after a change of Cargo.lock; `npm run build` in ui/ then puts the file into web/.
usage: licenses.py [--check]      --check only says whether the file is up to date"""
import collections, json, pathlib, re, subprocess, sys

ROOT = pathlib.Path(__file__).resolve().parent
OUT = ROOT / "ui/public/licenses-server.txt"
NAMES = re.compile(r"(licen[cs]e|copying|copyright|notice|unlicense)", re.I)
MIT = (
    "Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated "
    'documentation files (the "Software"), to deal in the Software without restriction, including without limitation '
    "the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and "
    "to permit persons to whom the Software is furnished to do so, subject to the following conditions:\n\n"
    "The above copyright notice and this permission notice shall be included in all copies or substantial portions of "
    'the Software.\n\nTHE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING '
    "BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO "
    "EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN "
    "ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER "
    "DEALINGS IN THE SOFTWARE."
)


def cargo(*args):
    return subprocess.run(["cargo", *args, "--locked"], cwd=ROOT, check=True, capture_output=True, encoding="utf-8").stdout


tree = cargo("tree", "-e", "normal", "--target", "x86_64-unknown-linux-musl", "--prefix", "none", "-f", "{p}")
used = {tuple(line.split()[:2]) for line in tree.splitlines() if line}
packages = [p for p in json.loads(cargo("metadata", "--format-version", "1"))["packages"] if (p["name"], "v" + p["version"]) in used and p["name"] != "grauri"]
packages.sort(key=lambda p: (p["name"], p["version"]))
# Many packages have the same text, so each one is there once.
texts = collections.OrderedDict()
for p in packages:
    found = [f for f in sorted(pathlib.Path(p["manifest_path"]).parent.iterdir()) if f.is_file() and NAMES.match(f.name)]
    raw = [f.read_text(encoding="utf-8", errors="replace").strip() for f in found]
    if not raw:
        assert "MIT" in p["license"], f"{p['name']} has no licence text: {p['license']}"
        raw = [f"Copyright (c) {', '.join(p['authors']) or 'the authors of ' + p['name']}\n\n{MIT}"]
    for text in raw:
        texts.setdefault(" ".join(text.split()), (text, []))[1].append(f"{p['name']} {p['version']}")
out = ["Licences of the Rust packages in Grauri", ""]
out += [f"{p['name']} {p['version']} ({p['license']}) {p['repository'] or ''}".rstrip() for p in packages]
for text, names in texts.values():
    out += ["", "=" * 80, ", ".join(names), "=" * 80, "", "\n".join(line.rstrip() for line in text.splitlines())]
new = "\n".join(out) + "\n"
if "--check" in sys.argv:
    if not OUT.is_file() or OUT.read_text(encoding="utf-8") != new:
        sys.exit("ui/public/licenses-server.txt is out of date: run licenses.py")
else:
    OUT.write_text(new, encoding="utf-8", newline="\n")
print(f"{len(packages)} packages, {len(texts)} texts")
