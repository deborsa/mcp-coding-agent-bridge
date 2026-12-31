"""Check repository links, example syntax and the Apache license."""
import hashlib
import json
from pathlib import Path
import re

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

print("Documentation and Apache license checked")
