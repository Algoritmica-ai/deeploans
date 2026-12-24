# Smart Mapper: a focused counterparty-file pilot

## The proposition

**Turn inconsistent counterparty files into a consistent, traceable loan dataset, with a clear queue of records that still need a decision.**

For a lending, credit-operations or data team receiving recurring files from borrowers or counterparties, the proposed paid pilot tests whether configured mapping, validation and field-level lineage improve that team's actual workflow.

The introductory Smart Mapper demo contains **12 synthetic records** from **Aster Lending** and **Lido Credit**, both fictional. It shows the review process using supplied mappings and a lightweight custom schema. Its results are illustrative; no customer adoption or savings have been established by the example.

The [controlled CLO challenge](examples/clo-challenge/README.md) adds evidence about the supplied mappings and current validation boundaries: 24 of 36 planted cases are detected, with zero false alarms on 725 unaffected observations. The missed cases are shown explicitly. These constructed-case results are not estimates of customer error rates or time savings.

## Proposed scope

Agree **two recurring source formats**, one target field specification and a small set of business checks. Use agreed sample deliveries to capture normal variations, plus a separate delivery where available to assess repeatability.

The pilot would produce:

- Documented mappings for the two formats, including date conventions, amounts, identifiers, currencies and status codes.
- A repeatable import that retains every input record and produces a common loan table.
- A ready subset and an exceptions queue with clear reasons and review actions.
- Field-level lineage connecting canonical values to their source files, rows, columns and transformation rules.
- A measured comparison with the team's current process and a recommendation on whether to extend the workflow.

The customer would provide an operational owner, authorised sample files, field definitions and someone able to resolve ambiguous source meanings. The parties would agree fee, timing, sample handling and success criteria before the pilot begins. No price, commitment or delivery date is assumed here.

## How to measure value

| Measure | Definition | Comparison |
| --- | --- | --- |
| Analyst time per file | Active minutes spent mapping, checking and preparing each file for the agreed next step. Track setup effort separately. | Current process against the pilot process on agreed, comparable files. |
| Share requiring manual review | Unique records requiring human attention divided by all input records. Count records separately from issues. | Review burden under the same agreed acceptance rules; inspect errors so fewer flags do not hide missed problems. |
| Time to resolve exceptions | Elapsed time from identifying an issue to a recorded resolution; separately note time waiting for the counterparty. | Existing handling against the pilot exceptions process, by issue type where practical. |

Agree quality checks alongside time measures: all rows accounted for, accurate agreed conversions, unresolved values made explicit, and source evidence available for sampled results. A faster process only helps if the resulting data meets the agreed requirements.

## What the demonstration establishes

The local example shows a concrete path from two supplied file formats to a common table, exceptions and lineage. It runs offline with Python 3.10 or later and the standard library, makes no AI calls and uses no real data. Missing or ambiguous conversions remain unresolved; amounts stay in their source currencies, with no combined FX total.

It does not establish automatic AI mapping, production readiness, compliance or measured savings. The code is a standalone demo within the Deeploans application library. A production integration, new document types or a wider set of counterparties would need separately agreed work.

## Suggested customer conversation

“Which two counterparty files do your analysts repeatedly reshape or check before they can use them? We can scope a paid pilot around those two formats, preserve the source evidence, and measure analyst time, the records needing review and the time taken to resolve exceptions.”

The immediate next step is to agree those two formats and the current-process baseline with the person who owns the workflow.
