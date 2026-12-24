# Smart Mapper validation record

Verified on 24 December 2026 using Python 3.12.

`python3 run_demo.py` completed successfully and regenerated the canonical table,
ready subset, exceptions, lineage, summary and self-contained HTML report.

`python3 -m unittest discover -s tests -v` passed all eight checks covering:

- Input-row and field-lineage reconciliation.
- Ambiguous and unknown values left unresolved.
- Duplicate snapshots retained and flagged individually.
- Exact monetary conversion and strict number conventions.
- A date requiring business-context review retained with an issue.
- Missing amounts distinguished from zero and leading-zero identifiers preserved.
- Reproducible outputs and exclusion of review records from the ready export.
- Recoverable source rows and raw values.

The included inputs yielded 12 canonical rows, 5 ready rows, 7 review rows,
7 blocking issues and 120 lineage entries. These are properties of the designed
synthetic fixture, not estimates of customer data quality.

The generated report passed JavaScript syntax and HTML structure checks. CSV
export logic was also exercised with Node: five ready rows, 120 lineage rows,
and the correct headers for an empty exceptions list. Rebuilding the report
produced identical bytes. Its
embedded dataset matches those counts, and it references no external scripts,
stylesheets or images. Visual browser rendering and interactive browser behavior
were not verified in this environment because a working Chromium executable was
unavailable. The report can be opened locally for that check.

## Controlled CLO challenge

The [additional challenge](examples/clo-challenge/README.md) runs the unchanged
normalizer on three supplied source formats. Its separate evaluator verifies
all 5,327 clean mapped values, 764 challenged rows retained, 24 detected cases
and 12 misses, zero false alarms on 725 unaffected observations, and 7,640
field-level source references. The 12 misses remain visible; READY is not an
independent assurance of correctness.

The Smart Mapper workflow runs this example and its controlled-result assertions
after the eight baseline tests. It checks that the committed baseline HTML and
compressed CLO HTML match regenerated output. Runtime measurements are separate from analyst setup or
review effort. No customer time-saving claim is made.

The CLO report and fixed evaluation answer key are stored as deterministic gzip
files with no filename or timestamp header. `run_all.py` restores the answer key
from the included gzip on every run, generates the ordinary HTML for local viewing,
and reproduces the compressed report. The generated uncompressed copies are
ignored by Git. Compression changes packaging only; decompressed bytes, evaluation
metrics and processor behavior are unchanged.
