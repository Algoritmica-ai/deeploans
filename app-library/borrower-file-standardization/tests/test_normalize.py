"""Risk-focused checks for the synthetic demo; standard-library unittest only."""
import copy
import csv
import importlib.util
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("normalize", ROOT / "normalize.py")
ENGINE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ENGINE)


class NormalizationSafetyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.result = ENGINE.normalize(ROOT, write=False)
        cls.by_id = {r["record_id"]: r for r in cls.result["records"]}

    def test_all_rows_and_fields_are_accounted_for(self):
        self.assertEqual(len(self.result["records"]), 12)
        self.assertEqual(len(self.result["lineage"]), 120)
        self.assertEqual(self.result["summary"]["ready_rows"], 5)
        self.assertEqual(self.result["summary"]["review_rows"], 7)
        self.assertEqual(self.result["summary"]["issue_count"], 7)
        self.assertEqual(len({r["record_id"] for r in self.result["records"]}), 12)
        for record in self.result["records"]:
            cells = [x for x in self.result["lineage"] if x["record_id"] == record["record_id"]]
            self.assertEqual({x["target_field"] for x in cells}, set(record))
            self.assertTrue(all(x["normalized_value"] == record[x["target_field"]] for x in cells))

    def test_missing_is_not_zero_and_identifiers_keep_zeros(self):
        self.assertIsNone(self.by_id["ASTER:3"]["outstanding_balance"])
        self.assertEqual(self.by_id["ASTER:4"]["outstanding_balance"], "0.00")
        self.assertEqual(self.by_id["ASTER:4"]["review_status"], "READY")
        self.assertEqual(self.by_id["ASTER:2"]["loan_id"], "0001")
        self.assertEqual(self.by_id["LIDO:2"]["borrower_id"], "000201")

    def test_ambiguous_values_remain_unresolved(self):
        self.assertIsNone(self.by_id["LIDO:3"]["maturity_date"])
        self.assertIsNone(self.by_id["LIDO:5"]["currency"])
        self.assertIsNone(self.by_id["LIDO:6"]["loan_status"])
        codes = {e["code"] for e in self.result["exceptions"]}
        self.assertIn("AMBIGUOUS_DATE", codes)
        self.assertIn("UNKNOWN_STATUS", codes)

    def test_duplicates_retained_and_all_flagged(self):
        duplicates = [r for r in self.result["records"] if r["counterparty_id"] == "ASTER" and r["loan_id"] == "0005"]
        self.assertEqual(len(duplicates), 2)
        self.assertTrue(all(r["review_status"] == "REVIEW" for r in duplicates))
        self.assertEqual(sum(e["code"] == "DUPLICATE_LOAN_SNAPSHOT" for e in self.result["exceptions"]), 2)

    def test_exact_money_and_strict_number_conventions(self):
        self.assertEqual(self.by_id["ASTER:2"]["outstanding_balance"], "125000.50")
        self.assertEqual(self.by_id["LIDO:2"]["outstanding_balance"], "125000.50")
        spec = self.result["mappings"]["sources"][0]["fields"]["outstanding_balance"]
        for invalid in ["1,23.00", "1.234,56", "NaN", "-12.00", "1.234"]:
            with self.assertRaises(ENGINE.ReviewNeeded):
                ENGINE.transform(invalid, spec)
        self.assertEqual(ENGINE.transform("999,999.99", spec)[0], "999999.99")

    def test_source_rows_and_raw_values_are_recoverable(self):
        for source in self.result["sources"]:
            for index, original in enumerate(source["rows"], start=2):
                row_id = f"{source['counterparty_id']}:{index}"
                evidence = [e for e in self.result["lineage"] if e["record_id"] == row_id and e["state"] != "DERIVED"]
                self.assertEqual(len(evidence), 7)
                for cell in evidence:
                    self.assertEqual(cell["source_file"], source["filename"])
                    self.assertEqual(cell["source_row"], index)
                    self.assertEqual(cell["raw_value"], original[cell["source_column"]])

    def test_maturity_review_preserves_parsed_value(self):
        self.assertEqual(self.by_id["ASTER:5"]["maturity_date"], "2025-11-30")
        evidence = next(e for e in self.result["lineage"] if e["record_id"] == "ASTER:5" and e["target_field"] == "maturity_date")
        self.assertEqual(evidence["state"], "MAPPED_REVIEW")

    def test_output_is_reproducible_and_ready_export_excludes_review(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            (base / "inputs").mkdir()
            for name in ["mappings.json", "schema.json"]:
                (base / name).write_bytes((ROOT / name).read_bytes())
            for original in (ROOT / "inputs").glob("*.csv"):
                (base / "inputs" / original.name).write_bytes(original.read_bytes())
            ENGINE.normalize(base)
            first = {p.name: p.read_bytes() for p in (base / "output").iterdir()}
            ENGINE.normalize(base)
            self.assertEqual(first, {p.name:p.read_bytes() for p in (base / "output").iterdir()})
            with (base / "output" / "ready_loans.csv").open(newline="") as handle:
                ready = list(csv.DictReader(handle))
            self.assertEqual(len(ready), 5)
            self.assertTrue(all(r["review_status"] == "READY" for r in ready))


if __name__ == "__main__":
    unittest.main()
