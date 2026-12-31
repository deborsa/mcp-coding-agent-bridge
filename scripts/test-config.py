"""Validate the public CLI against all provider combinations without credentials."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile

binary = sys.argv[1]
examples = Path(__file__).resolve().parents[1] / "examples"
for example in examples.glob("*.json"):
    subprocess.run([binary, "config", "validate", example], check=True)

base = json.loads((examples / "all-providers.json").read_text())
providers = base.pop("providers")
with tempfile.TemporaryDirectory() as temp:
    path = Path(temp) / "config.json"
    for mask in range(8):
        selected = {name: provider for i, (name, provider) in enumerate(providers.items())
                    if mask & (1 << i)}
        path.write_text(json.dumps(dict(base, providers=selected)))
        subprocess.run([binary, "config", "validate", path], check=True)
    path.write_text(json.dumps(dict(base, gateway_uid=base["agent_uid"])))
    if subprocess.run([binary, "config", "validate", path]).returncode == 0:
        raise AssertionError("accepted identical runner and gateway accounts")
    path.write_text(json.dumps(dict(base, projects_root=temp + "/missing")))
    check = subprocess.run([binary, "doctor", path], capture_output=True, text=True)
    if not check.returncode or "Canonical workspace" not in check.stdout:
        raise AssertionError("doctor did not diagnose missing root")
print("Configuration matrix and negative checks passed")
