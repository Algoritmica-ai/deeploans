# Smart Mapper CLO challenge — findings and customer walkthrough

## Decision

This version provides concrete evidence of configured file standardisation and exception routing on three synthetic source formats. It is suitable for an exploratory demonstration that shows both functioning controls and remaining gaps. It does not establish automatic interpretation of unseen files, complete CLO validation or a measured reduction in analyst effort.

The key result is 24 of 36 planted defect cases detected, with zero false alarms on 725 unaffected observations. Nine missed cases need additional cross-field controls; three require trusted borrower-reference information. All observations and original source fields remain available for inspection.

## What was tested

The starting point is the 761-row,58-column CLO collateral panel actually generated in the user's Hugging Face Space:100 initial facilities,60 subsequent additions, six monthly cutoffs from January through June 2026, base scenario and seed 42. The generator's original 59 consistency checks passed. Those checks apply to the original clean export, not to the deliberately corrupted variants.

Facilities were assigned deterministically to three fictional counterparties, keeping every period for a facility with the same source. Seven important loan fields were represented using different headings and conventions:

| Profile | Clean /  challenged rows | Conventions |
| --- | ---: | --- |
| A | 258 / 259 | Comma CSV, ISO dates, grouped dot-decimal balances, English state labels. |
| B | 255 / 256 | Semicolon CSV, day/month dates, comma-decimal balances, Italian state labels. |
| C | 248 / 249 | Tab-separated file, month/day dates, dot-decimal balances, numeric state codes. |

All 58 source columns were retained. The demo's canonical schema maps seven fields: facility ID, borrower ID, reporting date, balance, currency, maturity date and credit state. Source-specific state labels map to the original CLO meanings; Watchlist and Distressed are not reinterpreted as payment delinquency.

The processor was frozen before execution. Clean and challenged inputs used identical mapping contracts. A separate reference answer key, checked against the original CSV, recorded every expected value and planted change. It was never passed to the processor. The report combines processor findings with separately labelled post-run evaluation.

## Clean-control result

All 761 clean observations passed. Every one of 5,327 mapped field values matched the original reference exactly. Across the different source conventions,2,019 raw representations required formatting or label conversion. Balances were compared as exact decimals; no FX conversion or rounding of source balances was needed.

Valid controls remained correct and unflagged: nine zero-balance observations,28 Watchlist,19 Distressed, nine Prepaid and three Sold observations. The 601 legitimate repeat observations of facilities on later reporting dates were not mistaken for duplicates.

## Challenge result

The challenge adds 36 defect cases affecting 39 observations. Three added duplicate snapshots explain why the challenged file set contains 764 rows and why duplicate cases involve two affected rows each.

| Measure | Observed result |
| --- | ---: |
| Cases detected | 24 / 36 |
| Affected observations routed to review | 27 / 39 |
| Known affected observations accepted as READY | 12 |
| Unaffected observations falsely flagged | 0 / 725 |
| Input observations retained | 764 / 764 |
| Unchanged mapped field values preserved correctly | 5,321 / 5,321 |
| Field-level lineage entries verified | 7,640 |

The 24 detected cases produced 27 review flags because each of the three duplicate cases correctly flagged both observations. Eighteen invalid or missing values stayed unresolved. Three parsed maturity dates were retained but flagged for contextual review. No duplicates were merged or discarded. No missing value was guessed.

| Planted problem, once per source | Detected / cases | Interpretation |
| --- | ---: | --- |
| Missing balance | 3 / 3 | Requires source clarification; canonical amount remains blank. |
| Invalid amount format | 3 / 3 | Conflicts with the declared separator convention. |
| Invalid calendar date | 3 / 3 | No alternate date interpretation is guessed. |
| Unknown state label | 3 / 3 | Requires an approved explicit mapping. |
| Currency outside the source contract | 3 / 3 | The test contract permits EUR/GBP; another code requires review. |
| Maturity before reporting | 3 / 3 | Contextual review, not a conclusion that matured debt is inherently invalid. |
| Duplicate facility/date snapshot | 3 / 3 | Both observations retained and flagged. |
| Missing facility ID | 3 / 3 | Cannot silently manufacture an identifier. |
| Balance multiplied by 1,000 | 0 / 3 | Valid number syntax passes; source cross-field reconciliation is absent. |
| Default flag contradicts credit state | 0 / 3 | The flag is retained but is outside the seven-field validation. |
| Market value inconsistent with par and price | 0 / 3 | The relationship is not checked by the current demo. |
| Plausible but wrong borrower ID | 0 / 3 | Needs a trusted identity reference for this constructed case. |

## What the misses mean

Three inflated balances and three wrong borrower IDs entered the canonical output while marked READY. Six other misses occurred in retained source fields outside the canonical schema: default flags and market values. The 737 READY records therefore include 12 known problems; READY must always be described as passing the current rules.

The nine cross-field cases expose missing business controls. Balance reconciliation, default-state consistency and market-value arithmetic should be agreed against the relevant source contract and portfolio definitions before implementation.

The three borrower substitutions are different. Each affects a facility that appears only once, and the replacement borrower identifier is well formed and not otherwise present. There is no earlier snapshot contradicting it. Formatting rules cannot establish which borrower is correct; a trusted borrower/facility reference or counterparty confirmation is needed.

## Mapping effort and time

Setup involved three manually supplied source profiles,21 field bindings and three status dictionaries. The rules were not inferred by AI. Neither analyst mapping time nor review time was measured. Each rerun writes an ignored local execution receipt covering process startup, normalisation and file writing. These variable timings are omitted from the committed evidence and exclude setup, human investigation and customer-system integration; they are not a time-savings claim.

The planted mix was selected to exercise known behaviour and gaps. Its detection and false-alarm rates are results on this controlled suite, not estimates of real-bank error rates or production accuracy.

## A four-minute NatWest walkthrough

1. **Start with the three source formats.** Show an English balance with thousands separators, an Italian decimal-comma balance and a coded credit state. Inspect their common output and the exact source reference. Explain that mappings are supplied and can be reviewed.
2. **Open a missing balance.** Show the blank canonical amount, preserved source row and action asking the counterparty for clarification. The system does not replace absence with zero.
3. **Open a duplicate pair.** Show both records retained and flagged. Choosing the authoritative record remains an explicit review decision.
4. **Open an inflated balance that passed.** Show the known miss next to the processor result. Use it to ask which business checks, reconciliation totals and borrower references the customer's actual process relies on.

A defensible statement is: “With agreed mappings, we can standardise these three file formats, preserve the original evidence and direct supported exceptions to review. This controlled test also shows which additional controls and reference data a pilot must cover.”

The next evidence needed for a commercial claim is a customer-agreed pair of recurring source formats and exception policy, followed by a comparison with an analyst's current workflow. Mapping setup, investigation effort and corrections need to be counted before claiming savings.

## Verification and reproducibility

The independent evaluator checked the answer key against the original CSV; every declared mutation against actual source bytes; row retention; exact unaffected values; all 58 source columns; source-line references; and the unchanged processor. The case/row/field evidence is in `evaluation/results/`, and the original change log is in `fixtures/holdout/`.

Run `python3 run_all.py` from an extracted bundle to repeat processing, scoring and report generation. The original clean data and generator settings are included. No further hosted generation is required.

The HTML report's embedded data and JavaScript syntax were checked. Full visual browser testing remains outstanding because the execution environment had no usable browser executable.
