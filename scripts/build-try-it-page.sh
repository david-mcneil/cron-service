#!/usr/bin/env bash
# Builds one HTML file in which the service runs, for people who want to see how it
# works. It opens in a browser without a server and without a connection.
#
# Needs python3, and once: rustup target add wasm32-wasip1
set -euo pipefail
cd "$(dirname "$0")/.."

export CARGO_PROFILE_RELEASE_OPT_LEVEL=s CARGO_PROFILE_RELEASE_LTO=fat
export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_STRIP=symbols
target=${CARGO_TARGET_DIR:-target}
cargo build --locked --release --package try-it --target wasm32-wasip1

python3 - "$target/wasm32-wasip1/release/try_it.wasm" "$target/try-it.html" <<'PYTHON'
import base64, gzip, pathlib, sys

service, result = map(pathlib.Path, sys.argv[1:])
page = pathlib.Path("crates/try-it/page")
# In this order, because each file can use what the ones before it define.
scripts = "world session clock stage timeline messages items details panel guides main".split()
parts = {
    "/* STYLE */": (page / "style.css").read_text(),
    "/* SERVICE */": base64.b64encode(gzip.compress(service.read_bytes(), 9, mtime=0)).decode(),
    "/* SCRIPT */": "\n".join((page / f"{name}.js").read_text() for name in scripts),
}
html = (page / "index.html").read_text()
for place, content in parts.items():
    assert html.count(place) == 1, place
    html = html.replace(place, content)
result.write_text(html)
print(f"{result}: {result.stat().st_size / 1e6:.1f} MB")
PYTHON
