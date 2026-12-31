"""Check repository links, example syntax and dependency license metadata."""
import hashlib
import json
from pathlib import Path
import re
import subprocess

root = Path(__file__).resolve().parents[1]
license_hash = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"
if hashlib.sha256((root / "LICENSE").read_bytes()).hexdigest() != license_hash:
    raise SystemExit("Unexpected Apache-2.0 license text")

for doc in [*root.glob("*.md"), *root.glob("docs/**/*.md"), *root.glob("skills/**/*.md")]:
    for link in re.findall(r"\]\(([^)]+)\)", doc.read_text()):
        path = link.split("#", 1)[0]
        if path and "://" not in path and not (doc.parent / path).is_file():
            raise SystemExit(f"Broken link in {doc.name}")
    for example in re.findall(r"```json\n(.*?)\n```", doc.read_text(), re.S):
        json.loads(example)

# Flag new declarations for review. This does not verify attribution obligations.
reviewed = {
    "Apache-2.0", "Apache-2.0 OR MIT", "MIT", "MIT OR Apache-2.0",
    "MIT/Apache-2.0", "Unlicense OR MIT", "Zlib OR Apache-2.0 OR MIT",
    "MIT OR Apache-2.0 OR LGPL-2.1-or-later", "BSD-2-Clause OR Apache-2.0 OR MIT",
    "(MIT OR Apache-2.0) AND Unicode-3.0",
    "Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT",
}
metadata = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--locked", "--format-version", "1"], cwd=root
))
for package in metadata["packages"]:
    if package["license"] not in reviewed or package["source"] not in (
        None, "registry+https://github.com/rust-lang/crates.io-index"
    ):
        raise SystemExit(f"Review source and license for {package['name']}")
print("Documentation, Apache license and dependency metadata checked")
