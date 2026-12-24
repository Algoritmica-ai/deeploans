# Smart Mapper

Turn differently formatted counterparty files into one traceable loan table, and show which records still need a decision.

Smart Mapper is a standalone application in the Deeploans library. Its introductory example uses **12 entirely synthetic records** from two fictional counterparties, **Aster Lending** and **Lido Credit**. Supplied mappings convert their files into a lightweight custom canonical schema. Every input row is retained; exceptions and field-level lineage make the result reviewable.

## Run and open

Requirements: **Python 3.10 or later**, using only the Python standard library. No packages need to be installed. The demo runs offline, makes no AI calls and contains no real customer data.

From the repository root, run:

```bash
cd app-library/smart-mapper
python3 run_demo.py
```

Open `index.html` in a browser. A generated report is included so the sample can also be inspected without running Python. The report is self-contained and opens locally; no web server or account is required. Running the command again regenerates the data outputs and report from the configured inputs.

Run the focused checks from this directory:

```bash
python3 -m unittest discover -s tests -v
```

## Controlled CLO challenge

For the larger test, follow the [challenge guide](examples/clo-challenge/README.md). It takes a genuine synthetic CLO export from the deployed Hugging Face generator, represents it in three fictional counterparty formats, and tests 36 separately documented defects against the unchanged normalizer.

From this directory:

```bash
python3 examples/clo-challenge/run_all.py
```

Then open `examples/clo-challenge/Smart_Mapper_CLO_Challenge.html` in a browser. The command restores the included compressed answer key, runs the checks and generates the self-contained HTML. The [compressed report](examples/clo-challenge/Smart_Mapper_CLO_Challenge.html.gz) can also be decompressed and opened without rerunning the pipeline.

The clean control reproduces all 5,327 mapped field values. The challenged run retains all 764 observations, detects 24 of 36 planted cases, and raises no false alarms on 725 unaffected observations. The 12 misses remain visible: nine missing cross-field checks and three borrower substitutions requiring independent reference information. The 737 records passing the current rules include those 12 known problems.

The exercise uses 21 supplied field mappings; it does not demonstrate automatic schema discovery or measured analyst savings. The original source, exact mutations, separate answer key, evaluator and reusable run instructions accompany the report.

## What goes in

| Counterparty | Input | Conventions |
| --- | --- | --- |
| Aster Lending, fictional | `inputs/aster_lending_synthetic.csv` | English headings, comma-delimited CSV, day/month/year dates, decimal point, GBP |
| Lido Credit, fictional | `inputs/lido_credit_synthetic.csv` | Italian headings, semicolon-delimited CSV, ISO dates, decimal comma, EUR |

The examples deliberately include missing values, an ambiguous date, an unmapped status, duplicate loan snapshots and a maturity date requiring review. These are illustrative cases, not a representative estimate of a lender's data quality.

## What comes out

Generated data files are placed in `output/`, which is ignored by Git. The generated `index.html` report is kept in this directory and committed so the example can be opened immediately.

| File | Purpose |
| --- | --- |
| `output/canonical_loans.csv` | Every source row in the common schema, including rows requiring review. |
| `output/ready_loans.csv` | The subset passing the configured demo checks. |
| `output/exceptions.csv` | Individual issues, their affected records and fields, and suggested review actions. |
| `output/lineage.csv` | Source values, source locations, transformation rules and canonical values at field level, including the derivation of generated fields. |
| `output/summary.json` | Row counts, issue counts, configuration versions and row reconciliation. |
| `output/demo_data.json` | The consolidated data used to build the report. |
| `index.html` | Interactive local report with source previews, standard records, exceptions, lineage and CSV downloads. |

`READY` means only that a record passes this example's configured checks. `REVIEW` means that at least one configured blocking issue remains. Neither status is a credit decision or an approval to use the data in production. Counts of issues and affected records are separate measures.

## A short walkthrough

The included inputs produce **12 canonical records: 5 READY and 7 REVIEW**, with **7 blocking issues** and **120 field-level lineage entries**. These counts describe the synthetic example, not an expected result for customer files. All 12 input records are accounted for.

1. **Compare the inputs.** Show how the two counterparties describe equivalent fields using different headings and conventions.
2. **Inspect a ready record.** Select a loan in the standard table and trace a balance or date to its original file, row, column and conversion rule.
3. **Filter to records requiring review.** Inspect the issue and the proposed next action. An unresolved conversion leaves a blank canonical value, while preserving the original in lineage. A usable source value can remain populated when a separate cross-field or duplicate check requires review.
4. **Inspect the mappings.** Show that the conversions use explicit, supplied rules. A new interpretation must be agreed and configured; the example does not infer a mapping with AI.
5. **Export the results.** Compare all rows with the ready subset and use the exceptions and lineage files to explain the remaining work.

The useful question for a prospective customer is: **Could we apply this process to two of your recurring counterparty formats and measure the review effort?** See `PILOT_BRIEF.md` for a proposed paid-pilot scope.

## Configuration and data handling

`mappings.json` declares each input file, delimiter, source column, date format, numeric convention, permitted currency and status mapping. `schema.json` defines the demonstration fields, required values, types and applicable constraints. `normalize.py` applies the configured conversions and review checks; `build_report.py` renders the report using `report_template.html`.

Loan and borrower identifiers remain strings, including leading zeros. **When opening CSV files in a spreadsheet, import identifier columns as text** so the spreadsheet does not remove those zeros.

Amounts are represented as exact decimal strings in their stated source currency. Missing amounts remain distinct from zero. The demo performs no FX conversion and does not aggregate GBP and EUR into a combined monetary total.

All source records remain in the canonical output, including duplicate snapshots. Duplicate checks use counterparty, loan identifier and reporting date. The generated `record_id` identifies a source row within a run; it is not a permanent business key.

## Scope and next steps

This is a small, configured demonstration. Its canonical schema is not an ESMA, ECB or bank-approved reporting standard. It has no automatic AI schema discovery, reviewer approval workflow or connection to a bank system. Resolving a record means correcting the source or agreeing a mapping change and rerunning the demo; the report itself does not write decisions back to the data.

Before a pilot, agree the customer's field definitions, two recurring source formats and exception policy, then extend the mappings and validation where needed. Additional schema fields or business rules may require code changes. Establish an existing-process baseline before claiming time savings.

Smart Mapper is a **standalone demonstration within the Deeploans application library**. The [repository overview](../../readme.md) describes the existing ETL, API and MCP components. Connecting this example to an existing pipeline would require a reviewed adapter. The repository's current GitHub Pages workflow deploys the separate data-quality app; this demonstration has no hosted deployment configured.
