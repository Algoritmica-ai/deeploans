#!/usr/bin/env python3
"""Configured, local-only normalization of two synthetic borrower CSVs.

Run: python3 normalize.py
All file paths default to the directory containing this script. No external
packages, AI calls, database, network connection or API credentials are used.
"""

from __future__ import annotations

import csv
import json
import re
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path


BASE = Path(__file__).resolve().parent
EXCEPTION_FIELDS = ["record_id", "field", "code", "message", "action", "severity"]
LINEAGE_FIELDS = [
    "record_id", "counterparty_id", "source_file", "source_row", "target_field",
    "source_column", "raw_value", "normalized_value", "rule", "state", "mapping_version",
]


class ReviewNeeded(ValueError):
    """An individual value needs an explicit source clarification."""

    def __init__(self, code: str, message: str, action: str):
        super().__init__(message)
        self.code, self.message, self.action = code, message, action


def transform(raw: str, spec: dict, required: bool = True) -> tuple[str | None, str]:
    """Return a value and a human-readable deterministic transformation rule."""
    value = raw.strip()
    kind = spec["type"]
    if not value:
        if required:
            raise ReviewNeeded("MISSING_VALUE", "Required source value is blank.",
                               "Ask the counterparty to supply the value; do not infer it.")
        return None, "Optional blank preserved as null"
    if kind == "text":
        return value, "Trim surrounding whitespace; retain identifier as text"
    if kind == "currency":
        result = value.upper()
        if result not in spec["allowed"]:
            raise ReviewNeeded("UNSUPPORTED_CURRENCY", "Currency is not allowed by the source contract.",
                               "Confirm the currency and update the reviewed mapping if needed.")
        return result, "Uppercase explicit currency; validate against declared allowed values"
    if kind == "enum":
        if value not in spec["values"]:
            raise ReviewNeeded("UNKNOWN_STATUS", "Status label has no declared mapping.",
                               "Ask the counterparty what this label means, then approve an explicit mapping.")
        return spec["values"][value], f"Declared status map: {value} -> {spec['values'][value]}"
    if kind == "date":
        fmt = spec["format"]
        # A nonconforming slash date must not be interpreted by guessing locale.
        slash = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", value)
        if slash and fmt not in ("%d/%m/%Y", "%m/%d/%Y"):
            first, second = int(slash[1]), int(slash[2])
            if 1 <= first <= 12 and 1 <= second <= 12 and first != second:
                raise ReviewNeeded("AMBIGUOUS_DATE", "Slash date conflicts with the declared date format and has two possible interpretations.",
                                   "Confirm whether this means day/month or month/day; request a date in the declared format.")
        try:
            parsed = datetime.strptime(value, fmt).date()
            if parsed.strftime(fmt) != value:
                raise ValueError("noncanonical source format")
        except ValueError:
            raise ReviewNeeded("INVALID_DATE_FORMAT", f"Value is not a valid date in the declared format {fmt}.",
                               "Ask the counterparty to correct or confirm the date; no alternate format is assumed.") from None
        return parsed.isoformat(), f"Parse only declared date format {fmt}; emit ISO YYYY-MM-DD"
    if kind == "decimal":
        decimal_sep = spec["decimal_separator"]
        thousands_sep = spec["thousands_separator"]
        whole = rf"(?:\d+|\d{{1,3}}(?:{re.escape(thousands_sep)}\d{{3}})+)"
        pattern = rf"{whole}(?:{re.escape(decimal_sep)}\d{{1,2}})?"
        if not re.fullmatch(pattern, value):
            raise ReviewNeeded("INVALID_AMOUNT", "Amount violates the declared grouping, sign or two-decimal convention.",
                               "Confirm the original amount and number convention; no guessing or rounding is applied.")
        try:
            parsed = Decimal(value.replace(thousands_sep, "").replace(decimal_sep, "."))
        except InvalidOperation:
            raise ReviewNeeded("INVALID_AMOUNT", "Amount cannot be parsed exactly.", "Confirm the original amount.") from None
        return format(parsed.quantize(Decimal("0.01")), "f"), (
            f"Remove declared thousands separator {thousands_sep!r}; use decimal separator {decimal_sep!r}; "
            "exact Decimal; two decimal places; no FX conversion")
    raise ValueError(f"Unsupported mapping type: {kind}")


def normalize(base: Path = BASE, write: bool = True) -> dict:
    """Normalize configured inputs, retaining every input row and its lineage."""
    base = Path(base)
    mappings = json.loads((base / "mappings.json").read_text(encoding="utf-8"))
    schema = json.loads((base / "schema.json").read_text(encoding="utf-8"))
    field_specs = {f["name"]: f for f in schema["fields"]}
    field_names = list(field_specs)
    expected_names = ["record_id", "counterparty_id", "loan_id", "borrower_id", "reporting_date",
                      "outstanding_balance", "currency", "maturity_date", "loan_status", "review_status"]
    if field_names != expected_names:
        raise ValueError("Schema must contain the documented demo fields in their declared order.")
    records, exceptions, lineage, sources = [], [], [], []
    context = {}
    seen_sources = set()

    def add_issue(record_id, field, code, message, action):
        exceptions.append(dict(record_id=record_id, field=field, code=code,
                               message=message, action=action, severity="BLOCKING"))

    for source in mappings["sources"]:
        filename, counterparty = source["filename"], source["counterparty_id"]
        if Path(filename).name != filename:
            raise ValueError("Source filenames must be plain names within inputs/.")
        if counterparty in seen_sources:
            raise ValueError("This compact demo supports one source file per counterparty.")
        seen_sources.add(counterparty)
        expected_targets = set(field_names) - {"record_id", "counterparty_id", "review_status"}
        if set(source["fields"]) != expected_targets:
            raise ValueError(f"Incomplete or unexpected field mapping for {filename}")
        with (base / "inputs" / filename).open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle, delimiter=source["delimiter"])
            columns = reader.fieldnames or []
            if len(columns) != len(set(columns)):
                raise ValueError(f"Duplicate source column names in {filename}; mapping is ambiguous.")
            required_columns = {s["column"] for s in source["fields"].values()}
            missing_columns = required_columns - set(columns)
            if missing_columns:
                raise ValueError(f"Missing columns in {filename}: {sorted(missing_columns)}")
            raw_rows = []
            for raw in reader:
                source_row = reader.line_num
                if None in raw or any(v is None for v in raw.values()):
                    raise ValueError(f"Malformed CSV width in {filename}, line {source_row}; no output written.")
                if any("\n" in v or "\r" in v for v in raw.values()):
                    raise ValueError("This demo requires single-line CSV records for exact line references.")
                raw_rows.append(raw)
                record_id = f"{counterparty}:{source_row}"
                record = {field: None for field in field_names}
                record.update(record_id=record_id, counterparty_id=counterparty)
                context[record_id] = (filename, source_row, counterparty)
                for target, spec in source["fields"].items():
                    original = raw[spec["column"]]
                    state = "MAPPED"
                    try:
                        converted, rule = transform(original, spec, field_specs[target]["required"])
                        allowed = field_specs[target].get("allowed")
                        if converted is not None and allowed and converted not in allowed:
                            raise ValueError(f"Mapping yields a value outside the canonical schema: {target}")
                        minimum = field_specs[target].get("minimum")
                        if converted is not None and minimum is not None and Decimal(converted) < Decimal(minimum):
                            raise ReviewNeeded("BELOW_MINIMUM", "Value is below the configured schema minimum.",
                                               "Confirm the source amount and the applicable business rule.")
                    except ReviewNeeded as issue:
                        converted, rule, state = None, issue.message, "UNRESOLVED"
                        add_issue(record_id, target, issue.code, issue.message, issue.action)
                    record[target] = converted
                    lineage.append(dict(record_id=record_id, counterparty_id=counterparty,
                        source_file=filename, source_row=source_row, target_field=target,
                        source_column=spec["column"], raw_value=original,
                        normalized_value=converted, rule=rule, state=state,
                        mapping_version=mappings["mapping_version"]))
                if record["reporting_date"] and record["maturity_date"] and record["maturity_date"] < record["reporting_date"]:
                    add_issue(record_id, "maturity_date", "MATURITY_BEFORE_REPORTING",
                              "Maturity is before the reporting date. The parsed date is retained.",
                              "Confirm whether this is an overdue matured loan or a source error; review the business context.")
                records.append(record)
            sources.append(dict(filename=filename, counterparty_id=counterparty,
                counterparty_name=source["counterparty_name"], delimiter=source["delimiter"],
                columns=columns, rows=raw_rows, synthetic=True))

    by_business_key = defaultdict(list)
    for record in records:
        if record["loan_id"] and record["reporting_date"]:
            by_business_key[(record["counterparty_id"], record["loan_id"], record["reporting_date"])].append(record)
    for group in by_business_key.values():
        if len(group) > 1:
            for record in group:
                add_issue(record["record_id"], "loan_id", "DUPLICATE_LOAN_SNAPSHOT",
                          "Loan identifier occurs more than once for the same counterparty and reporting date. All rows are retained.",
                          "Ask the counterparty to confirm distinct facilities or the authoritative row; do not merge automatically.")
    affected = {e["record_id"] for e in exceptions if e["severity"] == "BLOCKING"}
    affected_fields = {(e["record_id"], e["field"]) for e in exceptions}
    for entry in lineage:
        if (entry["record_id"], entry["target_field"]) in affected_fields and entry["state"] == "MAPPED":
            entry["state"] = "MAPPED_REVIEW"
    for record in records:
        record["review_status"] = "REVIEW" if record["record_id"] in affected else "READY"
        filename, source_row, counterparty = context[record["record_id"]]
        for field, column, raw, rule in [
            ("record_id", "[source metadata]", f"{filename}:{source_row}", "Counterparty ID + ':' + source CSV line number"),
            ("counterparty_id", "[mapping configuration]", counterparty, "Explicit counterparty ID from mapping configuration"),
            ("review_status", "[validation results]", str(sum(e["record_id"] == record["record_id"] for e in exceptions)),
             "REVIEW if any blocking issue exists; otherwise READY"),
        ]:
            lineage.append(dict(record_id=record["record_id"], counterparty_id=counterparty,
                source_file=filename, source_row=source_row, target_field=field,
                source_column=column, raw_value=raw, normalized_value=record[field], rule=rule,
                state="DERIVED", mapping_version=mappings["mapping_version"]))
    field_order = {field: n for n, field in enumerate(field_names)}
    record_order = {r["record_id"]: n for n, r in enumerate(records)}
    lineage.sort(key=lambda e: (record_order[e["record_id"]], field_order[e["target_field"]]))
    exceptions.sort(key=lambda e: (record_order[e["record_id"]], field_order[e["field"]]))
    total_input = sum(len(s["rows"]) for s in sources)
    if total_input != len(records) or len(lineage) != len(records) * len(field_names):
        raise RuntimeError("Row or lineage reconciliation failed.")
    summary = dict(total_rows=len(records), ready_rows=len(records)-len(affected), review_rows=len(affected),
                   issue_count=len(exceptions), lineage_count=len(lineage), synthetic=True,
                   source_files=len(sources), mapping_version=mappings["mapping_version"],
                   schema_version=schema["schema_version"],
                   issue_counts_by_code=dict(sorted(Counter(e["code"] for e in exceptions).items())),
                   reconciliation={"input_rows":total_input, "canonical_rows":len(records),
                       "ready_plus_review":len(records), "passed":True})
    result = dict(summary=summary, records=records, exceptions=exceptions, lineage=lineage,
                  sources=sources, mappings=mappings, schema=schema)
    if write:
        output = base / "output"
        output.mkdir(exist_ok=True)
        for filename, rows, columns in [
            ("canonical_loans.csv", records, field_names),
            ("ready_loans.csv", [r for r in records if r["review_status"] == "READY"], field_names),
            ("exceptions.csv", exceptions, EXCEPTION_FIELDS),
            ("lineage.csv", lineage, LINEAGE_FIELDS),
        ]:
            with (output / filename).open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=columns)
                writer.writeheader()
                writer.writerows(rows)
        for filename, value in [("summary.json", summary), ("demo_data.json", result)]:
            (output / filename).write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return result


if __name__ == "__main__":
    result = normalize()
    print(json.dumps(result["summary"], indent=2))
