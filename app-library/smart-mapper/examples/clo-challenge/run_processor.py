#!/usr/bin/env python3
"""Run frozen demo code on the prepared clean and challenged inputs.

The processor is given inputs, mappings and schema only. The evaluator's answer
key stays in fixtures/holdout and is not passed to either processor invocation.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> None:
    fixtures = ROOT / "fixtures"
    manifest = json.loads((fixtures / "manifest.json").read_text())
    engine = ROOT / "engine" / "normalize.py"
    # In the repository this experiment must exercise the current application,
    # not a silently stale frozen copy. Standalone bundles retain the baseline.
    application_engine = ROOT.parents[1] / "normalize.py"
    if application_engine.exists():
        if application_engine.read_bytes() != engine.read_bytes():
            raise RuntimeError("The Smart Mapper application differs from this frozen experiment; review and update the controlled baseline explicitly.")
        engine = application_engine
    if sha256(engine) != manifest["normalizer_sha256"]:
        raise RuntimeError("The normalizer differs from the frozen baseline.")
    for relative, expected in manifest["files_sha256"].items():
        if sha256(fixtures / relative) != expected:
            raise RuntimeError("Fixture changed after its manifest was recorded: " + relative)
    if (fixtures / "clean/mappings.json").read_bytes() != (fixtures / "challenged/mappings.json").read_bytes():
        raise RuntimeError("The clean and challenged mappings must be identical.")
    results = {}
    for name in ("clean", "challenged"):
        destination = ROOT / "runs" / name
        destination.mkdir(parents=True, exist_ok=True)
        (destination / "inputs").mkdir(exist_ok=True)
        for path in (destination / "inputs").iterdir():
            if path.is_file():
                path.unlink()
        for path in (fixtures / name / "inputs").iterdir():
            shutil.copyfile(path, destination / "inputs" / path.name)
        for filename in ("mappings.json", "schema.json"):
            shutil.copyfile(fixtures / name / filename, destination / filename)
        shutil.copyfile(engine, destination / "normalize.py")
        started = time.perf_counter()
        result = subprocess.run(
            [sys.executable, str(destination / "normalize.py")],
            cwd=destination, text=True, capture_output=True, check=True,
        )
        elapsed = time.perf_counter() - started
        summary = json.loads((destination / "output/summary.json").read_text())
        results[name] = {
            "elapsed_seconds": round(elapsed, 6),
            "timing_scope": "One local Python process, CSV normalization, validation and output-file writes; excludes mapping and human review.",
            "normalizer_sha256": sha256(destination / "normalize.py"),
            "processor_inputs": ["inputs/", "mappings.json", "schema.json"],
            "answer_key_supplied_to_processor": False,
            "summary": summary,
        }
        print(json.dumps({"run": name, **results[name]}))
    (ROOT / "execution_receipt.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
