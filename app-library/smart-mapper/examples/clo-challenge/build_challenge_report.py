#!/usr/bin/env python3
"""Build the self-contained challenge report from completed, separately scored runs.

Run from any directory: python3 /path/to/build_challenge_report.py
No processing rules or reference labels are changed by this presentation step.
"""

from __future__ import annotations

import html
import json
import re
import shutil
import subprocess
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parent


def load(relative: str):
    return json.loads((ROOT / relative).read_text(encoding="utf-8"))


def esc(value: object) -> str:
    return html.escape(str(value), quote=True)


def raw(value: object) -> str:
    if value is None:
        return '<span class="tiny">No previous row</span>'
    text = json.dumps(value, ensure_ascii=False)
    return f'<code class="raw-value">{esc(text)}</code>'


def inspect(record_id: str, label: str | None = None) -> str:
    return (f'<button type="button" class="download inspect-button" '
            f'data-inspect-record="{esc(record_id)}">{esc(label or record_id)}</button>')


def safe_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c")


CASE_TITLES = {
    "missing_balance": "Missing balance",
    "invalid_amount": "Wrong number convention",
    "invalid_date": "Impossible reporting date",
    "unknown_status": "Unknown credit-state label",
    "unsupported_currency": "Currency outside the source contract",
    "maturity_before_reporting": "Maturity before reporting",
    "duplicate_snapshot": "Duplicate facility and date",
    "missing_facility_id": "Missing facility identifier",
    "balance_unit_shift": "Unannounced balance ×1,000",
    "default_flag_inconsistency": "Default flag contradicts credit state",
    "market_value_inconsistency": "Market value contradicts par and price",
    "wrong_obligor_reference": "Plausible but incorrect borrower ID",
}
SCOPE_TITLES = {
    "configured_check": "Configured checks",
    "unconfigured_cross_field_check": "Cross-field checks not configured",
    "reference_only_discrepancy": "Independent reference needed",
}


def case_table(cases: list[dict]) -> str:
    rows = []
    for case in cases:
        change = case["mutations"][0]
        duplicate = change["operation"] == "append_duplicate"
        before = (f'One existing observation <code>{esc(change["duplicates_record_id"])}</code>'
                  if duplicate else raw(change["before"]))
        after = (f'An identical 58-field observation was appended as <code>{esc(change["record_id"])}</code>. '
                 'Both rows remain in the output.' if duplicate else raw(change["after"]))
        codes = sorted({item["code"] for item in case["actual_issues"]})
        findings = '<br>'.join(f'<code>{esc(code)}</code>' for code in codes) or '<span class="muted">No processor finding</span>'
        detected = bool(case["detected"])
        result = ('<span class="badge ready">DETECTED</span><div class="tiny">Review required; not repaired</div>'
                  if detected else '<span class="badge missed">MISSED</span><div class="tiny">Passed current rules</div>')
        buttons = ''.join(inspect(rid) for rid in case["record_ids"])
        rows.append(
            f'<tr data-case-outcome="{"detected" if detected else "missed"}">'
            f'<td class="case-label"><strong>{esc(CASE_TITLES[case["type"]])}</strong>'
            f'<div class="tiny">{esc(case["profile_id"])} · {esc(SCOPE_TITLES[case["scope"]])}</div>'
            f'<details><summary>Test definition</summary><p class="note">{esc(case["description"])}</p>'
            f'<p class="tiny">{esc(case["case_id"])} · affected observations: {esc(", ".join(case["record_ids"]))}</p></details></td>'
            f'<td class="change-cell">{before}</td><td class="change-cell">{after}</td>'
            f'<td>{findings}</td><td>{result}</td><td class="inspect-cell">{buttons}</td></tr>'
        )
    return ('<div class="scroll"><table class="case-table"><thead><tr><th>Planted case</th>'
            '<th>Before · exact source text</th><th>After · submitted source text</th>'
            '<th>Actual processor finding</th><th>Evaluation</th><th>Inspect affected rows</th>'
            '</tr></thead><tbody id="case-rows">' + ''.join(rows) + '</tbody></table></div>')


def conversion_examples(clean: dict) -> str:
    cards = []
    for source in clean["sources"]:
        record = next(r for r in clean["records"] if r["counterparty_id"] == source["counterparty_id"])
        entries = {item["target_field"]: item for item in clean["lineage"] if item["record_id"] == record["record_id"]}
        example_rows = []
        for field, title in [("reporting_date", "Reporting date"), ("outstanding_balance", "Balance"), ("loan_status", "Credit state")]:
            entry = entries[field]
            example_rows.append(f'<tr><td>{title}</td><td>{raw(entry["raw_value"])}</td>'
                                f'<td>{raw(entry["normalized_value"])}</td></tr>')
        delimiter = {",": "comma", ";": "semicolon", "\t": "tab"}[source["delimiter"]]
        cards.append(f'<div class="conversion-card"><h3>{esc(source["counterparty_name"])}</h3>'
                     f'<p class="tiny">{esc(source["filename"])} · {delimiter} separated · clean control</p>'
                     '<div class="scroll"><table><thead><tr><th>Field</th><th>Raw input</th><th>Correct canonical value</th>'
                     '</tr></thead><tbody>' + ''.join(example_rows) + '</tbody></table></div>'
                     f'<p class="tiny">Facility {esc(record["loan_id"])} · source row {esc(record["record_id"])}</p></div>')
    return '<div class="conversion-grid">' + ''.join(cards) + '</div>'


def results_section(metrics: dict, cases: list[dict], clean: dict) -> str:
    tested = metrics["runs"]["challenged"]
    control = metrics["runs"]["clean"]
    scope_rows = []
    for scope in ("configured_check", "unconfigured_cross_field_check", "reference_only_discrepancy"):
        item = metrics["cases"]["by_scope"][scope]
        implication = {
            "configured_check": "Missing values, format/domain problems, maturity review and duplicate snapshots were flagged.",
            "unconfigured_cross_field_check": "Balance/par, default-state and market-value reconciliations need explicit rules.",
            "reference_only_discrepancy": "A plausible borrower ID needs independent evidence; its syntax alone is insufficient.",
        }[scope]
        scope_rows.append(f'<tr><td><strong>{esc(SCOPE_TITLES[scope])}</strong></td>'
                          f'<td><b>{item["detected"]} / {item["cases"]}</b></td><td>{implication}</td></tr>')
    by_type = {}
    for case in cases:
        by_type.setdefault(case["type"], case)
    missing_button = inspect(by_type["missing_balance"]["record_ids"][0], "Inspect missing balance")
    duplicate_button = inspect(by_type["duplicate_snapshot"]["record_ids"][0], "Inspect duplicate pair")
    missed_button = inspect(by_type["balance_unit_shift"]["record_ids"][0], "Inspect missed unit change")
    return f'''
<section class="section" id="test-results" role="tabpanel" aria-labelledby="tab-test-results">
<div class="panel outcome-panel"><div class="step">OBSERVED RESULT</div>
<h2>Supported exceptions are caught. Important checks are still missing.</h2>
<p>Across three fictional source formats, the unchanged processor caught <strong>{metrics['cases']['detected']} of {metrics['cases']['total']} planted cases</strong>.
It produced no false alarms on the <strong>{tested['unaffected_rows']} unaffected observations</strong> in the challenged files.
All <strong>{tested['rows']} submitted observations</strong> remain in the output.</p>
<div class="evaluation-warning"><strong>{tested['ready']} records passed the current rules — including {tested['confusion']['FN']} records with known planted defects.</strong>
The test evaluator identifies those misses using a separate answer key after processing. They are not warnings produced by the demo itself.</div>
<p class="note">{tested['review']} observations were sent to review for {metrics['cases']['detected']} detected cases.
Three duplicate cases affect six observations: both the original and the appended copy require review. A finding does not repair or approve a record.</p>
<div class="scroll"><table><thead><tr><th>Test scope</th><th>Cases detected</th><th>What the result means</th></tr></thead>
<tbody>{''.join(scope_rows)}</tbody></table></div></div>

<div class="panel" id="conversion-examples"><div class="step">CLEAN CONTROL · BEFORE ERRORS WERE ADDED</div>
<h2>Three formats produce the correct common values</h2>
<p>All <strong>{control['unchanged_mapped_cells_correct']:,} of {control['unchanged_mapped_cells']:,} mapped values</strong> match the original synthetic reference across {control['rows']} clean observations.
The run made <strong>{control['automatic_format_changes']:,} safe formatting or declared-label conversions</strong>.
These are conversions under supplied rules, not recovered missing values.</p>
{conversion_examples(clean)}
<p class="note">Valid controls stayed valid: nine zero balances, 28 Watchlist, 19 Distressed, nine Prepaid and three Sold observations.
The same facility appearing at different reporting dates is expected and was not treated as a duplicate.</p></div>

<div class="panel"><div class="toolbar"><div><div class="step">POST-RUN EVALUATION · SEPARATE ANSWER KEY</div>
<h2>All 36 planted cases, including the misses</h2></div><div class="filters" aria-label="Test case outcome">
<button type="button" class="filter active" data-case-filter="all">All cases</button>
<button type="button" class="filter" data-case-filter="missed">Missed only</button>
<button type="button" class="filter" data-case-filter="detected">Detected only</button></div></div>
<p class="note" id="case-count">Showing all 36 cases. Before/after values are literal source text; blank text is shown as "".</p>
{case_table(cases)}</div>

<div class="panel"><div class="step">EXPLORATORY CLIENT WALKTHROUGH</div><h2>A focused conversation with NatWest</h2>
<p>Use this as a reproducible illustration of configured standardisation and review, with the remaining controls visible.</p>
<div class="walkthrough-grid">
<div><span class="walk-number">1</span><h3>Compare the formats</h3><p>Show the three clean conversion examples. Agree which recurring customer formats and field definitions matter.</p><a class="text-link" href="#conversion-examples">View the clean conversions</a></div>
<div><span class="walk-number">2</span><h3>Keep a missing value unresolved</h3><p>Trace the absent amount to its source. The processor requests clarification and does not invent a balance.</p>{missing_button}</div>
<div><span class="walk-number">3</span><h3>Keep both duplicate observations</h3><p>Show the same facility and date twice, with a review finding on each. No source row disappears.</p>{duplicate_button}</div>
<div><span class="walk-number">4</span><h3>Expose a current limitation</h3><p>A balance multiplied by 1,000 still passes the syntax checks. Agree the cross-field reconciliation needed to catch it.</p>{missed_button}</div></div>
<div class="good" style="margin-top:20px"><strong>Proposed pilot question:</strong> Can we configure two recurring counterparty formats and the agreed business checks, then measure setup effort, review time and error outcomes against the existing process?</div></div>

<div class="panel" id="method"><div class="step">METHOD &amp; LIMITS</div><h2>What this evidence supports</h2>
<div class="grid2"><div><h3>Measured here</h3><ul class="method-list">
<li>Three source contracts and 21 field mappings were explicitly supplied, with three status dictionaries.</li>
<li>The same processor ran on clean and challenged files. It received inputs, mappings and schema, not the answer key.</li>
<li>All unchanged mapped values were retained correctly: {tested['unchanged_mapped_cells_correct']:,} of {tested['unchanged_mapped_cells']:,} in the challenged run.</li>
<li>{tested['invalid_fields_safely_null']} invalid fields stayed unresolved; three parsed maturity dates were retained with a contextual review flag. No automatic repair was performed.</li>
<li>Seven source fields are mapped into the common schema. All 58 fields remain in the source preview and exported source files.</li></ul></div>
<div><h3>Still to establish with a customer</h3><ul class="method-list">
<li>Automatic schema discovery and AI inference are outside this example; these mappings were provided.</li>
<li>The nine missed cross-field cases require additional business rules. The three wrong borrower IDs require independent reference evidence.</li>
<li>No analyst setup/review baseline or customer time saving has been measured.</li>
<li>These constructed cases do not estimate real-bank defect prevalence or general detection accuracy.</li>
<li>This does not validate CLO credit quality, tranche waterfalls or indenture compliance.</li></ul></div></div>
<p class="note">Data integrity, expected-value comparisons and report JavaScript syntax were checked. A full visual browser check remains outstanding because the execution environment has no usable browser executable.</p>
</div></section>
'''


EXTRA_CSS = r'''
.muted{color:var(--muted)}.outcome-panel{border-top:4px solid var(--teal)}.outcome-panel p{max-width:1000px}
.evaluation-warning{background:#fff1df;border:1px solid #e8c89f;border-left:4px solid #b76417;border-radius:8px;padding:15px 18px;margin:18px 0;color:#6b431b;font-size:14px}
.evaluation-warning strong{display:block;margin-bottom:5px}.badge.missed{background:#f9e4dc;color:#9a3e26}
.conversion-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:14px;margin:20px 0}.conversion-card{border:1px solid var(--line);border-radius:9px;padding:15px;background:#f9fbf9}.conversion-card h3{font-size:14px}.conversion-card table{font-size:12px}.conversion-card td,.conversion-card th{padding:9px 7px}.conversion-card code{font-size:11px}
.raw-value{white-space:pre-wrap;overflow-wrap:anywhere;display:inline-block;max-width:235px;line-height:1.55}.case-label{min-width:210px;max-width:280px}.case-label strong{font-size:13px}.case-label summary{font-size:11px}.change-cell{min-width:130px;max-width:240px}.inspect-cell{min-width:125px}.inspect-button{font-size:11px;display:inline-block;margin:0 4px 5px 0;padding:6px 9px}.case-table td{padding-top:15px;padding-bottom:15px}.case-table tr[data-case-outcome="missed"]{background:#fff9f4}.case-table tr[hidden]{display:none}
.walkthrough-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:22px;margin-top:24px}.walkthrough-grid>div{border:1px solid var(--line);border-radius:9px;padding:18px}.walkthrough-grid p{font-size:14px;color:var(--muted);margin:8px 0 15px}.walk-number{display:inline-flex;align-items:center;justify-content:center;width:27px;height:27px;border-radius:50%;background:var(--light);color:var(--teal);font-weight:750;margin-bottom:10px}.text-link{color:var(--teal);font-weight:650;font-size:13px}.method-list{margin:12px 0;padding-left:20px;color:var(--muted);font-size:14px}.method-list li{margin:9px 0}.test-record-note{margin-top:0;margin-bottom:18px}.test-record-note .tiny{color:#78583a}
@media(max-width:1050px){.conversion-grid{grid-template-columns:1fr}.conversion-card table{font-size:13px}.conversion-card code{font-size:12px}}
@media(max-width:700px){.walkthrough-grid{grid-template-columns:1fr}.evaluation-warning{padding:13px}.case-label{min-width:190px}}
'''


EXTRA_JS = r'''
function evaluationNotice(recordId){
 const cases=TEST.cases.filter(item=>item.record_ids.includes(recordId));
 if(!cases.length)return '';
 return `<div class="evaluation-warning test-record-note"><strong>Test evaluation, not processor finding</strong>${cases.map(item=>`<div>${item.detected?'The planted case was detected by the configured processor rules.':'The separate answer key shows a planted defect that the processor did not flag.'} <b>${esc(item.title)}</b><div class="tiny">${esc(item.description)}</div></div>`).join('')}</div>`;
}
document.addEventListener('click',event=>{
 const button=event.target.closest('[data-inspect-record]');if(!button)return;
 filter='ALL';document.getElementById('search').value='';selected=button.dataset.inspectRecord;
 document.querySelectorAll('[data-filter]').forEach(item=>item.classList.toggle('active',item.dataset.filter==='ALL'));
 document.querySelector('[data-tab="records"]').click();renderRows();renderDetail();
 document.getElementById('detail').scrollIntoView({behavior:'smooth',block:'start'});
});
document.querySelectorAll('[data-case-filter]').forEach(button=>button.addEventListener('click',()=>{
 const wanted=button.dataset.caseFilter;let visible=0;
 document.querySelectorAll('#case-rows tr').forEach(row=>{row.hidden=wanted!=='all'&&row.dataset.caseOutcome!==wanted;if(!row.hidden)visible++;});
 document.querySelectorAll('[data-case-filter]').forEach(item=>item.classList.toggle('active',item===button));
 document.getElementById('case-count').textContent=`Showing ${visible} of ${TEST.cases.length} cases. Before/after values are literal source text; blank text is shown as "".`;
}));
'''


def replace_once(text: str, before: str, after: str) -> str:
    count = text.count(before)
    if count != 1:
        raise ValueError(f"Expected one template match, found {count}: {before[:90]}")
    return text.replace(before, after, 1)


def build() -> Path:
    template = (ROOT / "engine/report_template.html").read_text(encoding="utf-8")
    data = load("runs/challenged/output/demo_data.json")
    clean = load("runs/clean/output/demo_data.json")
    metrics = load("evaluation/results/metrics.json")
    cases = load("evaluation/results/case_results.json")
    assert metrics["integrity_passed"] and data["summary"]["total_rows"] == metrics["runs"]["challenged"]["rows"]
    assert len(cases) == metrics["cases"]["total"]
    replacements = {
        "Smart Mapper | CLO collateral file review": "Smart Mapper | CLO counterparty challenge",
        '<span class="sub">CLO collateral file review</span>': '<span class="sub">CLO counterparty challenge</span>',
        "Hugging Face CLO export · borrower-file demo": "Controlled synthetic test · supplied mappings",
        "Generated CLO collateral. Traceable checks.": "Three formats. Known errors. Measured results.",
        "The CLO collateral CSV generated in Hugging Face is run through the existing Deeploans borrower-file demo. Explicit mappings preserve facility and obligor identifiers, source currencies, dates and credit states. Every input row is retained.": "A clean synthetic CLO portfolio was divided into three fictional counterparty formats. We tested the supplied mappings, planted 36 documented error cases, and compared the unchanged demo's outputs with a separate reference. Detected problems and missed problems are both shown.",
        '<button id="tab-records" role="tab" aria-selected="true"': '<button id="tab-records" role="tab" aria-selected="false"',
        '<section class="section" id="records" role="tabpanel" aria-labelledby="tab-records">': '<section class="section" id="records" role="tabpanel" aria-labelledby="tab-records" hidden>',
        'data-filter="READY">Ready</button>': 'data-filter="READY">Passed current rules</button>',
        '<th>Review</th>': '<th>Processor outcome</th>',
        'Select a loan ID to inspect its original values, transformations, and exceptions. “Ready” means it passed this demonstration’s rules.': 'Select a facility ID to inspect its original values, conversions and processor findings. “Passed current rules” is the processor’s READY status; 12 known planted defects passed those rules. Separate test-evaluation notes are labelled explicitly.',
        'Download ready rows · CSV': 'Download rows passing current rules · CSV',
        'Original CLO generator export': 'Three fictional counterparty submissions',
        'Every record below is synthetic. All original columns are retained here. No errors were added for this run; exceptions are the results of applying the existing demo checks to the generated data.': 'These are the challenged files actually given to the processor. All 58 source fields are retained; seven fields have different names or conventions in each fictional source. The 36 documented planted cases are evaluated in the Test results tab. Raw submitted values remain visible here.',
        'Column mappings, date conventions, decimal separators, units and status labels come from explicit configuration. IDs retain leading zeros. Missing amounts remain distinct from zero.': 'Column mappings, date conventions, decimal separators and status labels come from explicit configuration. Amounts are in currency units; no scaling or FX conversion occurs. Identifiers remain text. Missing amounts remain distinct from zero.',
        'This run tests whether an independently generated CLO collateral file can be mapped to the demo fields, reconciled without row loss, and inspected with field-level lineage. Source credit states are retained exactly. The source label SDD_CLO identifies the generator export; it is not a real counterparty.': 'The clean control tests whether three supplied source contracts produce the correct seven common fields. The challenged run tests known missing values, format and domain errors, duplicate snapshots and contextual maturity review. It also exposes nine unconfigured cross-field checks and three cases requiring independent borrower-reference evidence. CP_A, CP_B and CP_C are fictional source identifiers.',
        'The normalizer is unchanged from the borrower-file demo; the field mapping and allowed credit-state vocabulary are configured for CLO collateral. READY means data checks passed, including on distressed or defaulted loans. The maturity-before-reporting check may flag legitimately matured facilities for contextual review. No CLO waterfall, tranche, OC/IC, rating or indenture test is performed.': 'The normalizer is unchanged from the borrower-file demo. Passing the current rules does not establish that every source value is correct; twelve known planted defects pass in this test. A maturity-before-reporting finding requests context and does not prove that the date is invalid. No automatic mapping inference, automatic correction, measured customer savings, CLO waterfall or indenture validation is claimed.',
        '<h3>${esc(source.counterparty_id)}</h3>': '<h3>${esc(source.counterparty_name)}</h3>',
        "${esc(status)}</span>`;": "${esc(status==='READY'?'PASSED CURRENT RULES':status)}</span>`;",
    }
    for before, after in replacements.items():
        template = replace_once(template, before, after)
    template, count = re.subn(r'<p class="note">Generator:.*?</p>',
        '<p class="note">Source portfolio: <a href="https://algoritmica-synthetic-data-designer.hf.space">Hugging Face Synthetic Data Designer</a>, European CLO pack, base scenario, seed 42. The reference contains 761 observations, 160 facilities and six synthetic reporting dates from January to June 2026. This experiment reformats and perturbs that saved export.</p>',
        template, count=1)
    assert count == 1
    template = replace_once(template, '</style>', EXTRA_CSS + '\n</style>')
    template = replace_once(template, '<nav aria-label="Report sections" role="tablist">',
        '<nav aria-label="Report sections" role="tablist">\n<button id="tab-test-results" role="tab" aria-selected="true" aria-controls="test-results" data-tab="test-results">Test results</button>')
    template = replace_once(template, '</nav>', '</nav>\n' + results_section(metrics, cases, clean))
    template = replace_once(template, '__DEMO_DATA__', safe_json(data))
    test = {"cases": [{**case, "title": CASE_TITLES[case["type"]]} for case in cases]}
    template = replace_once(template, '<script>\n\'use strict\';',
        '<script id="test-data" type="application/json">' + safe_json(test) + '</script>\n<script>\n\'use strict\';')
    template = replace_once(template, "const DATA=JSON.parse(document.getElementById('demo-data').textContent);",
        "const DATA=JSON.parse(document.getElementById('demo-data').textContent);\nconst TEST=JSON.parse(document.getElementById('test-data').textContent);")
    original_metrics = "document.getElementById('metrics').innerHTML=[['',sum.total_rows,'Input records'],['ready',sum.ready_rows,'Ready under demo rules'],['review',sum.review_rows,'Records needing review'],['',sum.issue_count,'Individual exceptions']].map(([cls,n,title])=>`<div class=\"metric ${cls}\"><b>${esc(n)}</b><span>${esc(title)}</span></div>`).join('');"
    stats = [["ready", f"{metrics['cases']['detected']} / {metrics['cases']['total']}", "Planted cases detected"],
             ["review", metrics["cases"]["missed"], "Known cases missed"],
             ["", f"0 / {metrics['runs']['challenged']['unaffected_rows']}", "False alarms on unaffected rows"],
             ["", metrics["runs"]["challenged"]["rows"], "Submitted rows retained"]]
    new_metrics = "document.getElementById('metrics').innerHTML=" + safe_json(stats) + ".map(([cls,n,title])=>`<div class=\"metric ${cls}\"><b>${esc(n)}</b><span>${esc(title)}</span></div>`).join('');"
    template = replace_once(template, original_metrics, new_metrics)
    template = replace_once(template,
        "document.getElementById('reconciliation').textContent=`${sum.total_rows} input rows = ${sum.ready_rows} ready + ${sum.review_rows} for review. All rows retained. ${sum.lineage_count} field-level lineage entries. Exception counts may exceed affected-record counts.`;",
        "document.getElementById('reconciliation').textContent=`${sum.total_rows} input observations retained · ${sum.review_rows} sent to review · ${sum.ready_rows} passed current rules, including 12 known misses · ${sum.lineage_count.toLocaleString()} field-level source references.`;")
    template = replace_once(template,
        "</div>${badge(r.review_status)}</div>`+\n (issues.length?",
        "</div>${badge(r.review_status)}</div>`+evaluationNotice(r.record_id)+\n (issues.length?")
    template = replace_once(template, 'renderRows();renderDetail();\n</script>', EXTRA_JS + '\nrenderRows();renderDetail();\n</script>')
    # Guard against stale wording from the earlier single-source clean report.
    for stale in ('No errors were added for this run', 'The source label SDD_CLO', 'Original CLO generator export', 'All 59 generator checks passed'):
        assert stale not in template, stale
    target = ROOT / 'Smart_Mapper_CLO_Challenge.html'
    target.write_text(template, encoding='utf-8')
    scripts = re.findall(r'<script([^>]*)>([\s\S]*?)</script>', template)
    javascript = []
    for attrs, body in scripts:
        if 'application/json' in attrs:
            json.loads(body)
        else:
            javascript.append(body)
    syntax_checked = bool(shutil.which('node'))
    if syntax_checked:
        with tempfile.TemporaryDirectory() as temporary:
            check = Path(temporary) / 'report.js'
            check.write_text('\n'.join(javascript), encoding='utf-8')
            subprocess.run(['node', '--check', str(check)], check=True, capture_output=True, text=True)
    assert len(re.findall(r'<tr data-case-outcome="(?:detected|missed)"', template)) == len(cases)
    assert template.count('aria-selected="true" aria-controls="test-results"') == 1
    print(json.dumps({"report": str(target), "bytes": target.stat().st_size,
                      "case_rows": len(cases), "json_payloads": len(scripts) - len(javascript),
                      "javascript_syntax_passed": True if syntax_checked else None, "visual_browser_check": "outstanding"}))
    return target


if __name__ == '__main__':
    build()
