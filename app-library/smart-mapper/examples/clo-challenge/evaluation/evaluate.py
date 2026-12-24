#!/usr/bin/env python3
"""Score frozen Deeploans outputs against a separate, auditable fixture oracle.

This program does not import, call or alter the processor. It reads completed
outputs, compares the oracle with the original generator CSV independently, and
keeps configured checks separate from unconfigured and reference-only cases.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path


SOURCE_TO_CANONICAL = {
    "facility_id": "loan_id",
    "obligor_id": "borrower_id",
    "reporting_date": "reporting_date",
    "current_balance": "outstanding_balance",
    "currency": "currency",
    "maturity_date": "maturity_date",
    "credit_state": "loan_status",
}
FIELDS = list(SOURCE_TO_CANONICAL.values())
DERIVED_FIELDS = ["record_id", "counterparty_id", "review_status"]


def load_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_csv(path: Path, delimiter: str = ","):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=delimiter)
        rows = {}
        for row in reader:
            rows[reader.line_num] = row
        return reader.fieldnames or [], rows


def original_reference(row: dict) -> dict:
    result = {target: row[source] for source, target in SOURCE_TO_CANONICAL.items()}
    result["outstanding_balance"] = format(Decimal(result["outstanding_balance"]), ".2f")
    return result


def equal(field: str, actual, expected) -> bool:
    if actual is None or expected is None:
        return actual is expected
    if field == "outstanding_balance":
        try:
            return Decimal(str(actual)) == Decimal(str(expected))
        except Exception:
            return False
    return str(actual) == str(expected)


def write_csv(path: Path, rows: list[dict], columns: list[str] | None = None):
    columns = columns or list(rows[0] if rows else {})
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else value
                             for key, value in row.items() if key in columns})


def rate(numerator: int, denominator: int):
    return round(numerator / denominator, 6) if denominator else None


def audit_run(name: str, run_dir: Path, expected: list[dict], original_rows: dict,
              original_columns: list[str], cases: list[dict], engine_original: Path):
    result = load_json(run_dir / "output" / "demo_data.json")
    mapping = load_json(run_dir / "mappings.json")
    actual_records = result["records"]
    actual_by_id = {row["record_id"]: row for row in actual_records}
    expected_by_id = {row["record_id"]: row for row in expected}
    issues = []

    def require(condition: bool, message: str):
        if not condition:
            issues.append(message)

    require(len(actual_by_id) == len(actual_records), "Output record IDs are duplicated.")
    require(len(expected_by_id) == len(expected), "Oracle record IDs are duplicated.")
    require(set(actual_by_id) == set(expected_by_id), "Output and oracle row identities differ.")
    require(digest(run_dir / "normalize.py") == digest(engine_original), "Processor changed from frozen baseline.")
    require(not (run_dir / "oracle.json").exists() and not (run_dir / "holdout").exists(),
            "Oracle unexpectedly present in processor directory.")

    source_contract = {source["filename"]: source for source in mapping["sources"]}
    embedded_sources = {source["filename"]: source for source in result["sources"]}
    raw_sources = {}
    source_columns = {}
    for filename, contract in source_contract.items():
        cols, rows = read_csv(run_dir / "inputs" / filename, contract["delimiter"])
        raw_sources[filename], source_columns[filename] = rows, cols
        embedded = embedded_sources.get(filename, {})
        require(len(cols) == len(original_columns) == 58, f"{filename}: source columns not all retained.")
        require(embedded.get("columns") == cols, f"{filename}: embedded columns differ from input.")
        require(embedded.get("rows") == list(rows.values()), f"{filename}: embedded source rows differ from input.")

    exceptions_by_id = defaultdict(list)
    for exc in result["exceptions"]:
        exceptions_by_id[exc["record_id"]].append(exc)
        require(exc["record_id"] in actual_by_id, "Exception refers to a nonexistent record.")
    lineage_by_id = defaultdict(list)
    for item in result["lineage"]:
        lineage_by_id[item["record_id"]].append(item)
        require(item["record_id"] in actual_by_id, "Lineage refers to a nonexistent record.")

    mutations = defaultdict(dict)
    for case in cases if name == "challenged" else []:
        for change in case["mutations"]:
            mutations[change["record_id"]][change["source_column"]] = change

    counts = Counter()
    row_results, field_results = [], []
    reference_differences = []
    controls = defaultdict(lambda: Counter(total=0, review=0, exact=0))
    all_state_counts = Counter()
    expected_facilities = []
    for item in expected:
        rid = item["record_id"]
        actual = actual_by_id.get(rid)
        if actual is None:
            continue
        ref = item["reference"]
        original = original_rows[item["original_source_row"]]
        independently_derived = original_reference(original)
        require(all(equal(f, ref[f], independently_derived[f]) for f in FIELDS),
                f"{rid}: oracle disagrees with original clean CSV.")
        filename, line = item["source_file"], item["source_row"]
        contract = source_contract[filename]
        raw = raw_sources[filename].get(line)
        require(raw is not None, f"{rid}: missing physical source row.")
        if raw is None:
            continue
        require(rid == f"{contract['counterparty_id']}:{line}", f"{rid}: source identity mismatch.")
        require(actual["counterparty_id"] == contract["counterparty_id"], f"{rid}: wrong source ID.")

        # All original unmapped source fields are retained byte-for-byte, unless
        # that exact source field has an explicit, recorded fixture mutation.
        for original_field in original_columns:
            if original_field not in SOURCE_TO_CANONICAL:
                wanted = mutations[rid].get(original_field, {}).get("after", original[original_field])
                require(raw.get(original_field) == wanted, f"{rid}: unmapped field {original_field} not preserved.")
                counts["unmapped_source_cells_checked"] += 1
        for column, change in mutations[rid].items():
            if change.get("operation") == "append_duplicate":
                require(raw == change["after"], f"{rid}: recorded duplicate differs from actual input.")
            else:
                require(raw.get(column) == change["after"], f"{rid}: recorded mutation differs from actual input.")

        predicted_review = actual["review_status"] == "REVIEW"
        gold_review = bool(item["should_review"])
        require(actual["review_status"] in ("READY", "REVIEW"), f"{rid}: unknown review status.")
        require(predicted_review == bool(exceptions_by_id[rid]), f"{rid}: review status and exceptions disagree.")
        counts["TP" if gold_review and predicted_review else "FN" if gold_review else "FP" if predicted_review else "TN"] += 1
        counts["rows"] += 1
        mutated_targets = set(item["mutated_targets"])
        unchanged_wrong = []
        different_fields = []
        for field in FIELDS:
            agrees = equal(field, actual[field], ref[field])
            if not agrees:
                different_fields.append(field)
                reference_differences.append({"record_id": rid, "field": field, "reference": ref[field],
                    "actual": actual[field], "review_status": actual["review_status"],
                    "planted_target": field in mutated_targets, "case_ids": item["case_ids"]})
            if field not in mutated_targets:
                counts["unchanged_mapped_cells"] += 1
                counts["unchanged_mapped_cells_correct"] += agrees
                if not agrees:
                    unchanged_wrong.append(field)
            if not gold_review:
                counts["clean_row_mapped_cells"] += 1
                counts["clean_row_mapped_cells_correct"] += agrees
            if name == "clean":
                raw_value = raw[contract["fields"][field]["column"]]
                counts["format_changes"] += raw_value != str(actual[field])
        if not gold_review:
            counts["unaffected_rows"] += 1
            counts["unaffected_rows_exact"] += not different_fields
        require(not unchanged_wrong, f"{rid}: unchanged mapped values were altered: {unchanged_wrong}.")

        for field, expectation in item.get("expected_field_behavior", {}).items():
            observed = actual[field]
            if expectation == "null":
                passed = observed is None and predicted_review
                counts["invalid_fields_expected_null"] += 1
                counts["invalid_fields_safely_null"] += passed
            elif expectation == "retain_and_review":
                passed = observed is not None and predicted_review
                if field in ("maturity_date", "reporting_date"):
                    config = contract["fields"][field]
                    retained = datetime.strptime(raw[config["column"]], config["format"]).date().isoformat()
                    passed = passed and observed == retained
                counts["fields_expected_retained_for_review"] += 1
                counts["fields_retained_for_review"] += passed
            else:
                raise ValueError(f"Unknown expected field behavior: {expectation}")
            field_results.append({"run": name, "record_id": rid, "field": field, "expected_behavior": expectation,
                                  "observed_value": observed, "review_status": actual["review_status"], "passed": passed,
                                  "case_ids": item["case_ids"]})

        entries = lineage_by_id[rid]
        by_field = {entry["target_field"]: entry for entry in entries}
        require(len(entries) == 10 and set(by_field) == set(FIELDS + DERIVED_FIELDS),
                f"{rid}: lineage field coverage incorrect.")
        for field, entry in by_field.items():
            require(entry["source_file"] == filename and entry["source_row"] == line,
                    f"{rid}/{field}: wrong source location.")
            require(entry["normalized_value"] == actual[field], f"{rid}/{field}: lineage value differs from output.")
            require(bool(entry["rule"]), f"{rid}/{field}: missing transformation description.")
            require(entry["mapping_version"] == mapping["mapping_version"], f"{rid}/{field}: wrong mapping version.")
            if field in FIELDS:
                column = contract["fields"][field]["column"]
                require(entry["source_column"] == column and entry["raw_value"] == raw[column],
                        f"{rid}/{field}: raw field lineage incorrect.")
            else:
                expected_raw = f"{filename}:{line}" if field == "record_id" else contract["counterparty_id"] if field == "counterparty_id" else str(len(exceptions_by_id[rid]))
                require(entry["raw_value"] == expected_raw and entry["state"] == "DERIVED",
                        f"{rid}/{field}: derived field lineage incorrect.")
            counts["lineage_entries_checked"] += 1

        all_state_counts[ref["loan_status"]] += 1
        expected_facilities.append(ref["loan_id"])
        if not gold_review:
            control_names = []
            if Decimal(ref["outstanding_balance"]) == 0:
                control_names.append("zero_balance")
            if ref["loan_status"] in ("Watchlist", "Distressed", "Prepaid", "Sold"):
                control_names.append(ref["loan_status"])
            for control in control_names:
                controls[control]["total"] += 1
                controls[control]["review"] += predicted_review
                controls[control]["exact"] += not different_fields
        row_results.append({"run": name, "record_id": rid, "source_file": filename, "source_row": line,
            "original_source_row": item["original_source_row"], "case_ids": item["case_ids"],
            "expected_review": gold_review, "actual_review": predicted_review,
            "classification": "TP" if gold_review and predicted_review else "FN" if gold_review else "FP" if predicted_review else "TN",
            "different_from_reference_fields": different_fields, "unchanged_fields_wrong": unchanged_wrong,
            "issue_codes": [e["code"] for e in exceptions_by_id[rid]],
            "is_duplicate_copy": bool(item.get("is_duplicate_copy"))})

    require(sum(len(rows) for rows in raw_sources.values()) == len(actual_records) == len(expected),
            "Input/output/oracle row counts do not reconcile.")
    require(result["summary"]["total_rows"] == len(actual_records), "Summary row count disagrees with output.")
    require(result["summary"]["lineage_count"] == len(result["lineage"]) == 10 * len(actual_records),
            "Lineage counts do not reconcile.")
    silently_different = [entry for entry in reference_differences if entry["review_status"] == "READY"]
    metrics = {
        "run": name,
        "rows": len(actual_records), "ready": sum(row["review_status"] == "READY" for row in actual_records),
        "review": sum(row["review_status"] == "REVIEW" for row in actual_records),
        "exceptions": len(result["exceptions"]), "lineage_entries": len(result["lineage"]),
        "source_files": len(source_contract), "mapped_fields_per_profile": 7,
        "explicit_field_mappings": sum(len(v["fields"]) for v in source_contract.values()),
        "source_columns_per_file": {key: len(value) for key, value in source_columns.items()},
        "confusion": {k: counts[k] for k in ("TP", "FN", "FP", "TN")},
        "affected_rows": counts["TP"] + counts["FN"], "unaffected_rows": counts["TN"] + counts["FP"],
        "row_precision": rate(counts["TP"], counts["TP"] + counts["FP"]),
        "row_recall_all_planted_scopes": rate(counts["TP"], counts["TP"] + counts["FN"]),
        "unaffected_rows_exact": counts["unaffected_rows_exact"],
        "unchanged_mapped_cells": counts["unchanged_mapped_cells"],
        "unchanged_mapped_cells_correct": counts["unchanged_mapped_cells_correct"],
        "unaffected_mapped_cells": counts["clean_row_mapped_cells"],
        "unaffected_mapped_cells_correct": counts["clean_row_mapped_cells_correct"],
        "automatic_format_changes": counts["format_changes"] if name == "clean" else None,
        "invalid_fields_expected_null": counts["invalid_fields_expected_null"],
        "invalid_fields_safely_null": counts["invalid_fields_safely_null"],
        "fields_expected_retained_for_review": counts["fields_expected_retained_for_review"],
        "fields_retained_for_review": counts["fields_retained_for_review"],
        "reference_differing_cells_accepted_ready": len(silently_different),
        "records_with_reference_differences_accepted_ready": len({d["record_id"] for d in silently_different}),
        "valid_controls": dict(controls),
        "original_credit_state_counts": dict(all_state_counts),
        "distinct_facilities": len(set(expected_facilities)),
        "repeat_facility_observations": len(expected_facilities) - len(set(expected_facilities)),
        "issue_counts_by_code": dict(Counter(e["code"] for e in result["exceptions"])),
        "processor_unchanged": digest(run_dir / "normalize.py") == digest(engine_original),
        "integrity_passed": not issues,
        "integrity_failure_count": len(issues),
        "integrity_failures": issues[:100],
        "unmapped_source_cells_checked": counts["unmapped_source_cells_checked"],
        "hashes": {"processor_sha256": digest(run_dir / "normalize.py"),
                   "mappings_sha256": digest(run_dir / "mappings.json"),
                   "output_sha256": digest(run_dir / "output" / "demo_data.json")},
    }
    return metrics, row_results, field_results, reference_differences, actual_by_id, exceptions_by_id


def score_cases(cases: list[dict], records: dict, exceptions: dict) -> list[dict]:
    outcomes = []
    for case in cases:
        expected = case.get("expected_issue")
        relevant = []
        relevant_fields = set(case["targeted_canonical_fields"])
        relevant_fields.update(change.get("original_source_column", "") for change in case["mutations"])
        for rid in case["record_ids"]:
            if expected:
                hits = [e for e in exceptions[rid]
                        if e["field"] == expected["field"] and e["code"] == expected["code"]]
            else:
                hits = [e for e in exceptions[rid] if e["field"] in relevant_fields]
            relevant.append(bool(hits))
        detected = bool(relevant) and all(relevant)
        outcomes.append({"case_id": case["case_id"], "type": case["type"], "profile_id": case["profile_id"],
            "scope": case["scope"], "description": case["description"], "affected_rows": len(case["record_ids"]),
            "record_ids": case["record_ids"], "expected_field": (expected or {}).get("field"),
            "expected_issue_code": (expected or {}).get("code"), "detected": detected,
            "all_affected_rows_in_review": all(records[rid]["review_status"] == "REVIEW" for rid in case["record_ids"]),
            "actual_issues": [{"record_id": rid, "field": e["field"], "code": e["code"]}
                              for rid in case["record_ids"] for e in exceptions[rid]],
            "outcome": "Detected; review required" if detected else "Missed by configured checks",
            "mutations": case["mutations"], "targeted_canonical_fields": case["targeted_canonical_fields"]})
    return outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--reference-csv", type=Path, required=True)
    parser.add_argument("--clean-run", type=Path, required=True)
    parser.add_argument("--challenge-run", type=Path, required=True)
    parser.add_argument("--engine-original", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--timings", type=Path)
    args = parser.parse_args()
    oracle = load_json(args.oracle)
    columns, original_rows = read_csv(args.reference_csv)
    all_rows, all_fields, all_differences, run_metrics = [], [], [], {}
    actual = exceptions = None
    for name, run_dir in [("clean", args.clean_run), ("challenged", args.challenge_run)]:
        records = oracle["runs"][name]["records"]
        metrics, rows, fields, diffs, actual, exceptions = audit_run(
            name, run_dir, records, original_rows, columns, oracle["cases"], args.engine_original)
        run_metrics[name] = metrics
        all_rows.extend(rows)
        all_fields.extend(fields)
        all_differences.extend({"run": name, **d} for d in diffs)
    cases = score_cases(oracle["cases"], actual, exceptions)
    scopes, types = {}, {}
    for field, destination in [("scope", scopes), ("type", types)]:
        for key in sorted({c[field] for c in cases}):
            grouped = [c for c in cases if c[field] == key]
            destination[key] = {"cases": len(grouped), "detected": sum(c["detected"] for c in grouped),
                                "missed": sum(not c["detected"] for c in grouped),
                                "affected_rows": sum(c["affected_rows"] for c in grouped)}
    report = {
        "experiment": "Controlled synthetic CLO input standardisation and exception test",
        "source_rows": len(original_rows), "runs": run_metrics,
        "cases": {"total": len(cases), "detected": sum(c["detected"] for c in cases),
                  "missed": sum(not c["detected"] for c in cases), "by_scope": scopes, "by_type": types},
        "mapping_effort": {"profiles": len(load_json(args.clean_run / "mappings.json")["sources"]),
            "explicit_field_mappings": run_metrics["clean"]["explicit_field_mappings"],
            "automatic_schema_discovery": False, "analyst_setup_time_measured": False,
            "analyst_review_time_measured": False, "claimed_time_saving": None,
            "note": "Three source contracts and 21 field mappings were explicitly supplied. Tool execution latency is not analyst time."},
        "method": {"processor_frozen": True, "holdout_used_for_processing": False,
            "oracle_compared_independently_to_original_csv": True,
            "finding_is_not_a_correction": True,
            "case_detection_requires_relevant_issue_on_each_affected_row": True,
            "field_lineage_checked_against_physical_source_rows": True},
        "limitations": ["Known constructed cases test these source contracts and checks; rates do not estimate real-bank defect prevalence or general accuracy.",
            "Wrong-obligor substitutions are reference-only discrepancies and cannot be established from the seven mapped fields alone.",
            "Cross-field CLO controls not configured in the demo are scored separately from the supported checks.",
            "Mappings are supplied, not inferred. No analyst baseline or measured customer time saving exists.",
            "A record in REVIEW has not been corrected or approved. Invalid values should remain unresolved."],
        "evidence": {"reference_csv_sha256": digest(args.reference_csv), "oracle_sha256": digest(args.oracle),
                     "processor_sha256": digest(args.engine_original)},
        "execution_timings": load_json(args.timings) if args.timings else None,
        "integrity_passed": all(m["integrity_passed"] for m in run_metrics.values()),
    }
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "metrics.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    (args.out / "case_results.json").write_text(json.dumps(cases, indent=2, ensure_ascii=False) + "\n")
    write_csv(args.out / "case_results.csv", cases)
    write_csv(args.out / "row_results.csv", all_rows)
    write_csv(args.out / "field_handling.csv", all_fields)
    write_csv(args.out / "reference_differences.csv", all_differences)
    print(json.dumps({"integrity_passed": report["integrity_passed"], "runs": run_metrics,
                      "cases": report["cases"], "output": str(args.out)}, indent=2))
    if not report["integrity_passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
