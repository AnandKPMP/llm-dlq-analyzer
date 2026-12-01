"""
DLQ Batch Processor — Scheduled version
Watches dlq_inbox/ every 5 minutes, analyzes all JSON files, writes report to dlq_reports/.

Run: cd patterns/agents && ANTHROPIC_API_KEY=$(grep ANTHROPIC_API_KEY ../../.env | cut -d= -f2) python3 dlq_processor.py

Drop any JSON file into dlq_inbox/ and it will be picked up on the next run.
Processed files move to dlq_processed/.
Reports land in dlq_reports/ as timestamped JSON + text.
"""

import json
import os
import shutil
import schedule
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from util import llm_call

# ── Directories ───────────────────────────────────────────────────────────────
BASE = Path(__file__).parent
INBOX     = BASE / "dlq_inbox"
PROCESSED = BASE / "dlq_processed"
REPORTS   = BASE / "dlq_reports"

for d in (INBOX, PROCESSED, REPORTS):
    d.mkdir(exist_ok=True)

# ── Analysis chain (same 5 steps as dlq_analyzer.py) ─────────────────────────
ANALYSIS_STEPS = [
    """You are a data quality engineer. Analyze this failed Kafka event and identify all data quality issues.
List each issue on its own line as: ISSUE_TYPE: description
Issue types: NULL_REQUIRED_FIELD, INVALID_FORMAT, WRONG_TYPE, OUT_OF_RANGE, UNEXPECTED_VALUE, SCHEMA_DRIFT, SECURITY_RISK
Be specific — name the exact field and what is wrong with it.""",

    """Given these data quality issues, classify each one:
- Severity: CRITICAL / WARNING / INFO
- Root cause: upstream_bug / bad_client / schema_change / infra_issue / unknown
Format each as: [SEVERITY] issue — root_cause
Then add: OVERALL_SEVERITY: CRITICAL/WARNING/INFO""",

    """Given the severity classification, recommend the remediation action.
ACTION: DROP / REPAIR / REPROCESS / ESCALATE / MONITOR
REASON: one sentence
AUTO_FIX: yes/no
FIX_SCRIPT: one-line Python if yes, else n/a""",

    """Given the full analysis, output:
QUALITY_SCORE: 0-100
PRIMARY_ISSUE: single most important issue, max 10 words
ACTION: DROP/REPAIR/REPROCESS/ESCALATE/MONITOR
ONE_LINE_SUMMARY: what happened and what to do, max 20 words""",

    """Generate a Python fix_event(event: dict) -> dict function that fixes every field
that can be programmatically corrected. Leave fields requiring human judgment unchanged.
Output ONLY the Python function, no markdown, no explanation.
If the event cannot be auto-fixed, output exactly: fix_event = None  # requires human review""",
]


# ── Core: analyze one event through the chain ─────────────────────────────────
def analyze_event(event: dict) -> dict:
    result = json.dumps(event, indent=2)

    # Steps 1-4: analysis → classify → recommend → score
    for prompt in ANALYSIS_STEPS[:-1]:
        result = llm_call(f"{prompt}\n\nEvent data:\n{result}")

    # Parse Step 4 structured output
    lines = {line.split(":")[0].strip(): ":".join(line.split(":")[1:]).strip()
             for line in result.strip().split("\n") if ":" in line}

    action = lines.get("ACTION", "ESCALATE").strip()

    # Step 5: auto-fix only for REPROCESS events
    fix_script = None
    if action == "REPROCESS":
        fix_script = llm_call(f"{ANALYSIS_STEPS[-1]}\n\nEvent data:\n{result}").strip()

    return {
        "event_id": event.get("event_id", "unknown"),
        "quality_score": int(lines.get("QUALITY_SCORE", "0").split()[0]),
        "primary_issue": lines.get("PRIMARY_ISSUE", "unknown"),
        "action": action,
        "summary": lines.get("ONE_LINE_SUMMARY", ""),
        "fix_script": fix_script,
        "original_event": event,
    }


# ── DLQ hook: read all JSON files from inbox ──────────────────────────────────
def pull_dlq_records() -> list[tuple[Path, dict]]:
    """Read all .json files from dlq_inbox/. Returns (file_path, event) pairs."""
    records = []
    for path in sorted(INBOX.glob("*.json")):
        try:
            event = json.loads(path.read_text())
            # Handle both single event and list of events in one file
            if isinstance(event, list):
                for i, e in enumerate(event):
                    records.append((path, e))
            else:
                records.append((path, event))
        except json.JSONDecodeError as e:
            print(f"  [WARN] Could not parse {path.name}: {e}")
    return records


# ── Write results ─────────────────────────────────────────────────────────────
def write_report(results: list[dict], ops_report: str, run_ts: str):
    """Write full report JSON + human-readable text to dlq_reports/."""
    report = {
        "run_timestamp": run_ts,
        "event_count": len(results),
        "avg_quality_score": round(sum(r["quality_score"] for r in results) / len(results), 1),
        "action_summary": {
            action: sum(1 for r in results if r["action"] == action)
            for action in ("DROP", "REPAIR", "REPROCESS", "ESCALATE", "MONITOR")
            if any(r["action"] == action for r in results)
        },
        "events": results,
        "ops_report": ops_report,
    }

    json_path = REPORTS / f"report_{run_ts}.json"
    txt_path  = REPORTS / f"report_{run_ts}.txt"

    json_path.write_text(json.dumps(report, indent=2))

    # Human-readable text report
    lines = [
        f"DLQ REPORT — {run_ts}",
        f"{'='*60}",
        f"Events analyzed: {len(results)}",
        f"Avg quality score: {report['avg_quality_score']}/100",
        f"Actions: {report['action_summary']}",
        "",
        "INDIVIDUAL SCORES:",
    ]
    for r in sorted(results, key=lambda x: x["quality_score"]):
        bar = "█" * (r["quality_score"] // 10) + "░" * (10 - r["quality_score"] // 10)
        lines.append(f"  {r['event_id']} [{bar}] {r['quality_score']:3d}/100  {r['action']:<10}  {r['primary_issue']}")

    reprocess = [r for r in results if r["fix_script"]]
    if reprocess:
        lines += ["", "AUTO-FIX SCRIPTS:"]
        for r in reprocess:
            lines.append(f"\n# {r['event_id']}")
            lines.append(r["fix_script"])

    lines += ["", "OPS REPORT:", ops_report]
    txt_path.write_text("\n".join(lines))

    print(f"  → Report written: {txt_path.name}")
    return json_path, txt_path


# ── Move processed files to dlq_processed/ ───────────────────────────────────
def archive_processed(paths: set[Path]):
    for path in paths:
        dest = PROCESSED / path.name
        shutil.move(str(path), str(dest))
        print(f"  → Archived: {path.name}")


# ── Aggregation report ────────────────────────────────────────────────────────
def generate_ops_report(results: list[dict]) -> str:
    results_text = "\n".join(
        f"- {r['event_id']} | score={r['quality_score']} | action={r['action']} | {r['summary']}"
        for r in results
    )
    return llm_call(f"""You are a data platform ops lead. Analyze these {len(results)} DLQ events:

{results_text}

Write a concise ops report (under 150 words):
1. Overall health (avg score, % critical)
2. Top root causes
3. Immediate actions for on-call engineer
4. Systemic or one-off?""")


# ── Main batch run ────────────────────────────────────────────────────────────
def run_batch():
    run_ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    print(f"\n{'='*60}")
    print(f"DLQ PROCESSOR — {run_ts}")
    print(f"{'='*60}")

    records = pull_dlq_records()
    if not records:
        print("  No events in dlq_inbox/ — nothing to process.")
        return

    print(f"  Found {len(records)} event(s) to process...")

    # Dedup by event_id — same event in multiple files only processed once
    paths_seen = set()
    seen_ids = set()
    events = []
    for path, event in records:
        paths_seen.add(path)
        eid = event.get("event_id", id(event))
        if eid not in seen_ids:
            seen_ids.add(eid)
            events.append(event)

    dupes = len(records) - len(events)
    if dupes:
        print(f"  Skipped {dupes} duplicate event_id(s).")

    with ThreadPoolExecutor(max_workers=min(len(events), 10)) as executor:
        futures = [executor.submit(analyze_event, e) for e in events]
        results = [f.result() for f in futures]

    # Print scores
    print(f"\n  SCORES:")
    for r in sorted(results, key=lambda x: x["quality_score"]):
        bar = "█" * (r["quality_score"] // 10) + "░" * (10 - r["quality_score"] // 10)
        print(f"  {r['event_id']} [{bar}] {r['quality_score']:3d}/100  {r['action']}")

    avg = sum(r["quality_score"] for r in results) / len(results)
    print(f"\n  Avg quality: {avg:.0f}/100")

    # Alert threshold
    if avg < 50:
        print(f"  ⚠️  ALERT: Quality below threshold (50) — investigate immediately")

    # Generate ops report and write everything
    ops_report = generate_ops_report(results)
    write_report(results, ops_report, run_ts)

    # Archive processed files
    archive_processed(paths_seen)

    print(f"\n  Batch complete. Next run in 5 minutes.")


# ── Scheduler ────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("DLQ Processor started.")
    print(f"Watching: {INBOX}")
    print(f"Reports:  {REPORTS}")
    print("Runs every 5 minutes. Drop .json files into dlq_inbox/ to trigger processing.")
    print("Press Ctrl+C to stop.\n")

    # Run once immediately on start
    run_batch()

    # Then every 5 minutes
    schedule.every(5).minutes.do(run_batch)

    while True:
        schedule.run_pending()
        time.sleep(10)
