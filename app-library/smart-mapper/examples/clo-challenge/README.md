# Smart Mapper — controlled CLO file challenge

Run date: 24 December 2026. All data and counterparties are synthetic.

## Open and rerun

Run the command below, then open the generated `Smart_Mapper_CLO_Challenge.html` in a browser. The report is self-contained and includes the test scorecard, all 36 cases, source previews, record inspection and field-level lineage. Read `CLO_Challenge_Findings.md` for the findings and a suggested customer walkthrough.

To reproduce processing, independent scoring and the HTML from the frozen fixtures:

```bash
python3 run_all.py
```

Python 3.10+ and its standard library are sufficient. This command makes no network or AI calls and submits no additional Hugging Face generation job. It restores `fixtures/holdout/oracle.json` from the included `oracle.json.gz` on every run, then rewrites the derived run outputs, evaluation results, execution timing receipt and report. Run it in an extracted working copy when retaining the delivered timing receipt matters.

The repository includes `Smart_Mapper_CLO_Challenge.html.gz`. To view the report without rerunning the pipeline, decompress it with an archive tool or run:

```bash
python3 -m gzip --decompress Smart_Mapper_CLO_Challenge.html.gz
```

Then open `Smart_Mapper_CLO_Challenge.html`. The HTML and answer key use deterministic gzip packaging; their decompressed content is unchanged. Generated uncompressed copies are ignored by Git. `run_all.py` also regenerates the compressed HTML for comparison with the committed report.

Runtime measurements are kept in the ignored `execution_receipt.json`; committed evaluation evidence and the compressed HTML exclude variable timings and regenerate identically. `run_all.py` exits with an error if expected detection, missed-case, false-alarm, unresolved-field or source-integrity results change.

The original clean portfolio was generated in the deployed Hugging Face Space. The clean and challenged files are controlled transformations of that genuine export, not another generative-model run.

## Folder guide

| Path | Purpose |
| --- | --- |
| `reference/` | Original 761-row Hugging Face export, generator manifest and effective YAML configuration. |
| `engine/normalize.py` | Frozen, unchanged borrower-file demo processor from PR 99. |
| `fixtures/clean/` | Three valid counterparty formats and their supplied mapping contracts. |
| `fixtures/challenged/` | The same three formats with the recorded planted defects. |
| `fixtures/holdout/` | Compressed reference answer key (`oracle.json.gz`) and before/after defect manifest, used only for scoring. |
| `fixtures/manifest.json` | Input integrity hashes, source provenance and manual configuration count. |
| `runs/clean/output/` | Clean-control canonical data, exceptions, lineage and summary. |
| `runs/challenged/output/` | Challenged canonical data, exceptions, lineage and summary. |
| `evaluation/evaluate.py` | Independent evaluator. |
| `evaluation/results/` | Machine-readable metrics and case/row/field results. |
| `execution_receipt.json` | Measured local processor execution times; excludes analyst work. |
| `build_fixtures.py` | Reproducible transformation and defect-construction script. |
| `build_challenge_report.py` | Presentation builder, run after scoring. |
| `Smart_Mapper_CLO_Challenge.html.gz` | Compressed, self-contained report; decompress to view or regenerate with `run_all.py`. |

When run inside the repository, the example requires the parent Smart Mapper processor to match the frozen baseline byte for byte and executes that parent file. A standalone extracted copy can use the included frozen engine.

The processor receives only each run's source files, mappings and schema. The reference answer key is not passed to it. Post-run evaluation annotations in the report are labelled separately from processor findings.

## Regenerate the fixtures

To inspect reproducibility without replacing the frozen fixture folder, write to a fresh directory:

```bash
python3 build_fixtures.py --source reference/CLO_Synthetic_Panel.csv --schema engine/clo_schema.json --normalizer engine/normalize.py --generation-manifest reference/CLO_Generator_Run_Manifest.json --output fixtures_regenerated
```

The builder deliberately refuses a nonempty output directory. Original and regenerated fixture hashes can be compared before adopting any new inputs.

## Important interpretation

The 737 challenged records marked READY mean they passed the current configured rules. Twelve of those records contain known planted problems. They are not 737 independently verified clean records.

A review flag is not an automatic correction. Missing or invalid values stay unresolved; duplicates remain in the output; contextual maturity-date questions require a person. The results describe these designed test cases, not real-bank error prevalence or general detection accuracy. Three source profiles and 21 field mappings were manually supplied. Analyst setup time, review time and savings have not been measured.

Full browser rendering and interaction verification remains outstanding because a usable browser executable was unavailable. The data pipeline, independent audit, report data and JavaScript syntax were checked; see the included verification evidence for the exact scope.

## Sources and licence

Generator: https://algoritmica-synthetic-data-designer.hf.space

Original demo: https://github.com/Algoritmica-ai/deeploans/pull/99

Frozen demo commit: a2be87091569f0aabdcc8f47792965360326ee74

Generator source: https://github.com/Algoritmica-ai/deeploans/tree/main/synthetic-data-designer

Smart Mapper belongs to the Deeploans repository, which is licensed under Apache 2.0; its LICENSE is included. This bundle retains the existing processor and adds synthetic fixtures, evaluation and presentation code for the controlled experiment.
