#!/usr/bin/env python3
"""Re-run Smart Mapper's controlled CLO test, score it and build the report."""
from pathlib import Path
import gzip
import json
import subprocess
import sys

ROOT = Path(__file__).resolve().parent


def write_gzip(source: Path, destination: Path) -> None:
    """Store deterministic gzip bytes without a filename or timestamp header."""
    with destination.open("wb") as output:
        with gzip.GzipFile(filename="", mode="wb", fileobj=output, mtime=0) as compressed:
            compressed.write(source.read_bytes())


def run(script: str, *args: str) -> None:
    result = subprocess.run([sys.executable, str(ROOT / script), *args], cwd=ROOT,
                            text=True, capture_output=True)
    if result.returncode:
        print(result.stdout, end="")
        print(result.stderr, end="", file=sys.stderr)
        raise SystemExit(result.returncode)
    print(f"Passed: {script}")


def verify_results(metrics: dict) -> None:
    """Acceptance criteria for the fixed, independently labelled experiment.

    Known misses are part of the baseline. A future improvement must explicitly
    update its evidence and expectations rather than quietly changing the story.
    """
    def require(actual, expected, label):
        if actual != expected:
            raise AssertionError(f"{label}: expected {expected!r}, got {actual!r}")

    require(metrics["integrity_passed"], True, "independent audit")
    require(metrics["cases"]["total"], 36, "planted cases")
    require(metrics["cases"]["detected"], 24, "detected cases")
    require(metrics["cases"]["missed"], 12, "known missed cases")
    control, challenged = metrics["runs"]["clean"], metrics["runs"]["challenged"]
    for key, expected in {"rows": 761, "ready": 761, "review": 0,
                          "unchanged_mapped_cells_correct": 5327,
                          "automatic_format_changes": 2019}.items():
        require(control[key], expected, "clean " + key)
    for key, expected in {"rows": 764, "ready": 737, "review": 27,
                          "exceptions": 27, "lineage_entries": 7640,
                          "unchanged_mapped_cells_correct": 5321,
                          "invalid_fields_safely_null": 18,
                          "fields_retained_for_review": 3,
                          "reference_differing_cells_accepted_ready": 6}.items():
        require(challenged[key], expected, "challenged " + key)
    require(challenged["confusion"], {"TP": 27, "FN": 12, "FP": 0, "TN": 725},
            "row-level detection and false alarms")
    for scope, expected in {
        "configured_check": (24, 24, 0),
        "unconfigured_cross_field_check": (9, 0, 9),
        "reference_only_discrepancy": (3, 0, 3),
    }.items():
        item = metrics["cases"]["by_scope"][scope]
        require((item["cases"], item["detected"], item["missed"]), expected, scope)
    for name, result in metrics["runs"].items():
        require(result["processor_unchanged"], True, name + " processor identity")
        require(result["integrity_failure_count"], 0, name + " integrity failures")
        require(result["unchanged_mapped_cells_correct"], result["unchanged_mapped_cells"],
                name + " unchanged values")
        require(result["source_files"], 3, name + " source files")
        require(list(result["source_columns_per_file"].values()), [58, 58, 58],
                name + " full source column preservation")
        for state, item in result["valid_controls"].items():
            require(item["review"], 0, name + " valid control " + state)
            require(item["exact"], item["total"], name + " exact control " + state)


if __name__ == "__main__":
    # The committed gzip is the fixed answer key. Restore it on every run so
    # a modified generated copy cannot silently change the evaluation oracle.
    oracle = ROOT / "fixtures/holdout/oracle.json"
    oracle.write_bytes(gzip.decompress(oracle.with_suffix(".json.gz").read_bytes()))
    run("run_processor.py")
    run("evaluation/evaluate.py",
        "--oracle", str(ROOT / "fixtures/holdout/oracle.json"),
        "--reference-csv", str(ROOT / "reference/CLO_Synthetic_Panel.csv"),
        "--clean-run", str(ROOT / "runs/clean"),
        "--challenge-run", str(ROOT / "runs/challenged"),
        "--engine-original", str(ROOT / "engine/normalize.py"),
        "--out", str(ROOT / "evaluation/results"))
    # Runtime measurements stay in the ignored execution receipt; omitting them
    # from committed evaluation evidence makes regeneration deterministic.
    metrics = json.loads((ROOT / "evaluation/results/metrics.json").read_text())
    verify_results(metrics)
    run("build_challenge_report.py")
    report = ROOT / "Smart_Mapper_CLO_Challenge.html"
    write_gzip(report, report.with_suffix(".html.gz"))
    print(json.dumps({
        "report": str(ROOT / "Smart_Mapper_CLO_Challenge.html"),
        "cases_detected": metrics["cases"]["detected"],
        "cases_missed": metrics["cases"]["missed"],
        "integrity_passed": metrics["integrity_passed"],
        "acceptance_checks_passed": True,
    }, indent=2))
