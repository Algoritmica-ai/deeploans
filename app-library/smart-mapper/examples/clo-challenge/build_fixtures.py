#!/usr/bin/env python3
"""Create deterministic counterparty files and a separate, held-out test oracle.

This program formats and perturbs an existing synthetic CLO export. It does not
generate credit data, call the normalizer, or use its output to assign labels.
Only Python's standard library is required.
"""

from __future__ import annotations

import argparse
import copy
import csv
import hashlib
import json
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path


CANONICAL = {
    "facility_id": "loan_id",
    "obligor_id": "borrower_id",
    "reporting_date": "reporting_date",
    "current_balance": "outstanding_balance",
    "currency": "currency",
    "maturity_date": "maturity_date",
    "credit_state": "loan_status",
}
STATES = ["Performing", "Watchlist", "Distressed", "Defaulted", "Recovered", "Prepaid", "Sold", "Matured"]
PROFILES = [
    {
        "id": "CP_A", "name": "Counterparty A (fictional)", "filename": "counterparty_a.csv",
        "delimiter": ",", "date_format": "%Y-%m-%d", "decimal": ".", "thousands": ",", "group_amount": True,
        "columns": dict(zip(CANONICAL, ["Facility Reference", "Borrower Reference", "As Of Date", "Principal Balance", "Currency Code", "Contractual Maturity", "Credit State"])),
        "status_labels": dict(zip(STATES, STATES)),
    },
    {
        "id": "CP_B", "name": "Counterparty B (fictional)", "filename": "counterparty_b.csv",
        "delimiter": ";", "date_format": "%d/%m/%Y", "decimal": ",", "thousands": ".", "group_amount": True,
        "columns": dict(zip(CANONICAL, ["id_finanziamento", "id_debitore", "data_rilevazione", "saldo_residuo", "divisa", "scadenza", "stato_credito"])),
        "status_labels": dict(zip(STATES, ["regolare", "sorveglianza", "deteriorato", "default", "recuperato", "rimborsato", "ceduto", "scaduto"])),
    },
    {
        "id": "CP_C", "name": "Counterparty C (fictional)", "filename": "counterparty_c.tsv",
        "delimiter": "\t", "date_format": "%m/%d/%Y", "decimal": ".", "thousands": ",", "group_amount": False,
        "columns": dict(zip(CANONICAL, ["loanRef", "customerRef", "reportDate", "outstandingPrincipal", "currencyIso", "legalFinalDate", "creditCode"])),
        "status_labels": dict(zip(STATES, ["10", "20", "30", "40", "50", "60", "70", "80"])),
    },
]
CASE_TYPES = [
    ("missing_balance", "outstanding_balance", "MISSING_VALUE", "configured_check", "Required balance removed; no value may be guessed."),
    ("invalid_amount", "outstanding_balance", "INVALID_AMOUNT", "configured_check", "Amount uses separators inconsistent with the declared source convention."),
    ("invalid_date", "reporting_date", "INVALID_DATE_FORMAT", "configured_check", "Reporting date is 30 February, an impossible calendar date."),
    ("unknown_status", "loan_status", "UNKNOWN_STATUS", "configured_check", "Source status has no declared interpretation."),
    ("unsupported_currency", "currency", "UNSUPPORTED_CURRENCY", "configured_check", "USD is outside this demonstration source contract, which permits EUR and GBP."),
    ("maturity_before_reporting", "maturity_date", "MATURITY_BEFORE_REPORTING", "configured_check", "Contractual maturity is replaced by a past date; contextual review is needed, not automatic correction."),
    ("duplicate_snapshot", "loan_id", "DUPLICATE_LOAN_SNAPSHOT", "configured_check", "A second identical facility/date snapshot is appended; both observations need review and must be retained."),
    ("missing_facility_id", "loan_id", "MISSING_VALUE", "configured_check", "Required facility identifier removed; it cannot be inferred safely."),
    ("balance_unit_shift", "outstanding_balance", None, "unconfigured_cross_field_check", "Balance multiplied by 1,000 without declaring a unit change; unchanged current_par provides an additional reconciliation field."),
    ("default_flag_inconsistency", None, None, "unconfigured_cross_field_check", "A Performing facility is labelled default_flag=Y; the unmodified credit state and flag contradict one another."),
    ("market_value_inconsistency", None, None, "unconfigured_cross_field_check", "Market value is increased by 12,345.67 while par and price stay unchanged."),
    ("wrong_obligor_reference", "borrower_id", None, "reference_only_discrepancy", "A single-observation June facility is assigned a new plausible obligor ID; external reference evidence is needed to know the ID is wrong."),
]


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def amount(value: str | Decimal, profile: dict) -> str:
    number = Decimal(value)
    rendered = format(number, ",.2f" if profile["group_amount"] else ".2f")
    if profile["decimal"] == ",":
        rendered = rendered.translate(str.maketrans({",": ".", ".": ","}))
    return rendered


def date(value: str, profile: dict) -> str:
    return datetime.strptime(value, "%Y-%m-%d").strftime(profile["date_format"])


def reference(row: dict[str, str]) -> dict[str, str]:
    result = {target: row[source] for source, target in CANONICAL.items()}
    result["outstanding_balance"] = format(Decimal(row["current_balance"]), ".2f")
    return result


def render_row(row: dict[str, str], profile: dict) -> dict[str, str]:
    result = {}
    for column, value in row.items():
        target = profile["columns"].get(column, column)
        if column in ("reporting_date", "maturity_date"):
            value = date(value, profile)
        elif column == "current_balance":
            value = amount(value, profile)
        elif column == "credit_state":
            value = profile["status_labels"][value]
        result[target] = value
    return result


def mapping(profile: dict) -> dict:
    fields = {}
    for source, target in CANONICAL.items():
        item = {"column": profile["columns"][source]}
        if source in ("facility_id", "obligor_id"):
            item["type"] = "text"
        elif source in ("reporting_date", "maturity_date"):
            item.update(type="date", format=profile["date_format"])
        elif source == "current_balance":
            item.update(type="decimal", decimal_separator=profile["decimal"], thousands_separator=profile["thousands"])
        elif source == "currency":
            item.update(type="currency", allowed=["EUR", "GBP"])
        elif source == "credit_state":
            item.update(type="enum", values={label: state for state, label in profile["status_labels"].items()})
        fields[target] = item
    return {"filename": profile["filename"], "counterparty_id": profile["id"],
            "counterparty_name": profile["name"], "delimiter": profile["delimiter"], "fields": fields}


def save_csv(path: Path, rows: list[dict], columns: list[str], delimiter: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, delimiter=delimiter, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--schema", type=Path, required=True)
    parser.add_argument("--normalizer", type=Path, required=True, help="Read only, for the recorded frozen source hash.")
    parser.add_argument("--generation-manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent / "fixtures")
    args = parser.parse_args()
    if args.output.exists() and any(args.output.iterdir()):
        parser.error("Output directory must be empty or absent; choose a fresh directory.")
    with args.source.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        source_columns = reader.fieldnames or []
        original_rows = list(reader)
    if len(source_columns) != 58 or len(set(source_columns)) != len(source_columns):
        parser.error("Expected the genuine 58-column CLO export.")
    if not original_rows or any(None in row or any(v is None for v in row.values()) for row in original_rows):
        parser.error("Empty or malformed source CSV.")
    if not set(CANONICAL).issubset(source_columns):
        parser.error("Required reference columns are missing.")

    facilities = sorted({row["facility_id"] for row in original_rows})
    owners = {facility: index % len(PROFILES) for index, facility in enumerate(facilities)}
    frequencies = Counter(row["facility_id"] for row in original_rows)
    partitions = {profile["id"]: [] for profile in PROFILES}
    for source_line, row in enumerate(original_rows, 2):
        partitions[PROFILES[owners[row["facility_id"]]]["id"]].append((source_line, row))
    schema = json.loads(args.schema.read_text(encoding="utf-8"))
    schema["schema_version"] = "demo-clo-challenge-1.0"
    schema["note"] = "Seven explicit CLO field mappings per fictional source. Credit-state meanings are retained. The existing normalizer and checks are unchanged."
    for field in schema["fields"]:
        if field["name"] == "counterparty_id":
            field["description"] = "Configured fictional source identifier CP_A, CP_B or CP_C."
    config = {"mapping_version": "clo-counterparty-challenge-1.0", "synthetic": True,
              "note": "21 manually supplied field mappings; no automatic mapping discovery. Amounts are in currency units, with no scaling or FX conversion.",
              "sources": [mapping(profile) for profile in PROFILES]}
    oracle = {"version": 1, "canonical_fields": list(CANONICAL.values()),
              "source_sha256": sha256(args.source), "runs": {"clean": {"records": []}, "challenged": {"records": []}}, "cases": []}
    source_stats = []

    for profile_index, profile in enumerate(PROFILES):
        source = partitions[profile["id"]]
        clean_rows = [render_row(row, profile) for _, row in source]
        challenged_rows = copy.deepcopy(clean_rows)
        records = []
        for line, (source_line, row) in enumerate(source, 2):
            records.append({"record_id": f"{profile['id']}:{line}", "source_file": profile["filename"],
                            "source_row": line, "original_source_row": source_line, "reference": reference(row),
                            "case_ids": [], "mutated_targets": [], "should_review": False,
                            "expected_field_behavior": {}, "is_duplicate_copy": False})
        clean_records = copy.deepcopy(records)
        eligible = [index for index, (_, row) in enumerate(source)
                    if row["credit_state"] == "Performing" and Decimal(row["current_balance"]) > 0
                    and row["default_flag"] == "N" and Decimal(row["current_balance"]) == Decimal(row["current_par"])]
        singleton_candidates = [index for index in eligible if frequencies[source[index][1]["facility_id"]] == 1]
        if not singleton_candidates:
            raise RuntimeError("Need a single-observation facility for the reference-only control.")
        reference_only_index = singleton_candidates[-1]
        selected = []
        selected_facilities = set()
        for index in eligible:
            facility = source[index][1]["facility_id"]
            if index != reference_only_index and facility not in selected_facilities:
                selected.append(index)
                selected_facilities.add(facility)
            if len(selected) == 11:
                break
        if len(selected) != 11:
            raise RuntimeError("Insufficient distinct eligible facilities.")
        selected.append(reference_only_index)

        for case_index, ((kind, target, code, scope, description), row_index) in enumerate(zip(CASE_TYPES, selected)):
            original_line, original = source[row_index]
            record = records[row_index]
            raw = challenged_rows[row_index]
            case_id = f"{profile['id']}_{kind}"
            case = {"case_id": case_id, "type": kind, "profile_id": profile["id"], "source_file": profile["filename"],
                    "record_ids": [record["record_id"]], "expected_review": True, "scope": scope,
                    "expected_issue": {"field": target, "code": code} if code else None,
                    "mutations": [], "targeted_canonical_fields": [target] if target else [], "description": description}
            record.update(case_ids=[case_id], mutated_targets=[target] if target else [], should_review=True)
            if scope == "configured_check" and kind != "duplicate_snapshot":
                record["expected_field_behavior"][target] = "retain_and_review" if kind == "maturity_before_reporting" else "null"

            def change(source_column: str, after: str, operation: str = "replace") -> None:
                column = profile["columns"].get(source_column, source_column)
                before = raw[column]
                raw[column] = after
                case["mutations"].append({"record_id": record["record_id"], "source_row": record["source_row"],
                                          "original_source_row": original_line, "source_column": column,
                                          "original_source_column": source_column, "before": before, "after": after,
                                          "operation": operation})

            if kind == "missing_balance":
                change("current_balance", "")
            elif kind == "invalid_amount":
                change("current_balance", "1,234.56" if profile["decimal"] == "," else "1.234,56")
            elif kind == "invalid_date":
                change("reporting_date", {"%Y-%m-%d": "2026-02-30", "%d/%m/%Y": "30/02/2026", "%m/%d/%Y": "02/30/2026"}[profile["date_format"]])
            elif kind == "unknown_status":
                change("credit_state", "UNCONFIRMED")
            elif kind == "unsupported_currency":
                change("currency", "USD")
            elif kind == "maturity_before_reporting":
                change("maturity_date", date("2020-01-31", profile))
            elif kind == "duplicate_snapshot":
                copy_line = len(challenged_rows) + 2
                challenged_rows.append(copy.deepcopy(raw))
                duplicate = copy.deepcopy(record)
                duplicate.update(record_id=f"{profile['id']}:{copy_line}", source_row=copy_line, is_duplicate_copy=True)
                record["mutated_targets"] = []
                duplicate["mutated_targets"] = []
                records.append(duplicate)
                case["record_ids"].append(duplicate["record_id"])
                case["targeted_canonical_fields"] = []
                case["mutations"].append({"record_id": duplicate["record_id"], "source_row": copy_line,
                                          "original_source_row": original_line, "source_column": "[entire row]",
                                          "original_source_column": "[entire row]", "before": None, "after": copy.deepcopy(raw),
                                          "operation": "append_duplicate", "duplicates_record_id": record["record_id"]})
            elif kind == "missing_facility_id":
                change("facility_id", "")
            elif kind == "balance_unit_shift":
                change("current_balance", amount(Decimal(original["current_balance"]) * 1000, profile))
            elif kind == "default_flag_inconsistency":
                change("default_flag", "Y")
            elif kind == "market_value_inconsistency":
                change("market_value", format(Decimal(original["market_value"]) + Decimal("12345.67"), ".2f"))
            elif kind == "wrong_obligor_reference":
                new_id = f"OBL9000{profile_index + 1}"
                assert new_id not in {row["obligor_id"] for row in original_rows}
                assert frequencies[original["facility_id"]] == 1
                change("obligor_id", new_id)
            else:
                raise AssertionError(kind)
            oracle["cases"].append(case)

        columns = [profile["columns"].get(column, column) for column in source_columns]
        assert len(columns) == len(set(columns)) == 58
        for run, rows, refs in [("clean", clean_rows, clean_records), ("challenged", challenged_rows, records)]:
            save_csv(args.output / run / "inputs" / profile["filename"], rows, columns, profile["delimiter"])
            oracle["runs"][run]["records"].extend(refs)
        source_stats.append({"profile_id": profile["id"], "filename": profile["filename"],
                             "clean_rows": len(clean_rows), "challenged_rows": len(challenged_rows),
                             "columns": len(columns), "delimiter": profile["delimiter"],
                             "date_format": profile["date_format"], "decimal_separator": profile["decimal"],
                             "thousands_separator": profile["thousands"], "supplied_field_mappings": 7})

    for run in ("clean", "challenged"):
        write_json(args.output / run / "mappings.json", config)
        write_json(args.output / run / "schema.json", schema)
        rows = oracle["runs"][run]["records"]
        assert len({row["record_id"] for row in rows}) == len(rows)
    assert len(oracle["runs"]["clean"]["records"]) == len(original_rows)
    assert len(oracle["runs"]["challenged"]["records"]) == len(original_rows) + 3
    assert len(oracle["cases"]) == 36
    assert sum(row["should_review"] for row in oracle["runs"]["challenged"]["records"]) == 39
    write_json(args.output / "holdout" / "oracle.json", oracle)
    write_json(args.output / "holdout" / "defect_manifest.json", oracle["cases"])
    manifest_rows = [{"case_id": c["case_id"], "type": c["type"], "profile_id": c["profile_id"],
                      "source_file": c["source_file"], "record_ids": ";".join(c["record_ids"]),
                      "scope": c["scope"], "expected_code": (c["expected_issue"] or {}).get("code", ""),
                      "description": c["description"], "mutations_json": json.dumps(c["mutations"], ensure_ascii=False)} for c in oracle["cases"]]
    save_csv(args.output / "holdout" / "defect_manifest.csv", manifest_rows, list(manifest_rows[0]), ",")
    hashes = {str(path.relative_to(args.output)): sha256(path)
              for path in sorted(args.output.rglob("*")) if path.is_file()}
    manifest = {
        "version": 1, "synthetic": True, "purpose": "Controlled test of supplied mappings and existing validation; not a customer benchmark.",
        "source_file": args.source.name, "source_sha256": sha256(args.source), "original_rows": len(original_rows),
        "original_columns": source_columns, "normalizer_sha256": sha256(args.normalizer),
        "generator": json.loads(args.generation_manifest.read_text(encoding="utf-8")),
        "partition_rule": "Sort all facility_id values, assign rank modulo 3 to CP_A/CP_B/CP_C, retain source row order within each file.",
        "profiles": source_stats, "clean_rows": len(original_rows), "challenged_rows": len(original_rows) + 3,
        "planted_cases": 36, "affected_rows": 39, "unaffected_challenged_rows": len(original_rows) - 36,
        "configured_check_cases": 24, "unconfigured_cross_field_cases": 9, "reference_only_cases": 3,
        "manual_setup": {"source_profiles": 3, "field_mappings": 21, "status_dictionaries": 3,
                         "mapping_discovery": "Manual supplied configuration; no model inference.",
                         "analyst_minutes": None, "time_savings_measured": False},
        "oracle_policy": "holdout/ is separate from the processor directories. The processor must receive only each run's inputs, mappings and schema.",
        "files_sha256": hashes,
    }
    write_json(args.output / "manifest.json", manifest)
    print(json.dumps({key: manifest[key] for key in ["clean_rows", "challenged_rows", "planted_cases", "affected_rows", "unaffected_challenged_rows", "configured_check_cases", "unconfigured_cross_field_cases", "reference_only_cases"]}, indent=2))


if __name__ == "__main__":
    main()
