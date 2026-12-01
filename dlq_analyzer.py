"""
Dead Letter Queue Analyzer — LLM Chain Pattern
Simulates failed Kafka/Flink events and runs them through a 4-step analysis chain.

Run: cd patterns/agents && ANTHROPIC_API_KEY=$(grep ANTHROPIC_API_KEY ../../.env | cut -d= -f2) python3 dlq_analyzer.py
"""

import json
from concurrent.futures import ThreadPoolExecutor
from util import llm_call

# ── Sample failed events (simulating a dead letter queue) ─────────────────────
# These are the kinds of events Flink would reject and park in DLQ / S3

FAILED_EVENTS = [
    {
        "event_id": "evt_001",
        "event_type": "checkout_complete",
        "user_id": None,
        "timestamp": "2024-13-45T99:00:00Z",  # invalid date
        "amount": 149.99,
        "currency": "USD",
        "items": [{"sku": "ABC123", "qty": 2}]
    },
    {
        "event_id": "evt_002",
        "event_type": "user_signup",
        "user_id": "usr_8821",
        "timestamp": "2024-01-15T08:30:00Z",
        "email": "not-an-email",             # malformed email
        "country": "XX",                     # invalid country code
        "referral_source": None
    },
    {
        "event_id": "evt_003",
        "event_type": "ad_impression",
        "user_id": "usr_4492",
        "timestamp": "2024-01-15T09:15:00Z",
        "campaign_id": "",                   # empty required field
        "impression_cost": -0.005,           # negative cost
        "placement": "feed"
    },
    {
        "event_id": "evt_004",
        "event_type": "CHECKOUT_COMPLETE",   # duplicate of evt_001, wrong case
        "user_id": "usr_1234",
        "timestamp": "2024-01-15T10:00:00Z",
        "amount": "one hundred dollars",     # wrong type — string not float
        "currency": "DOLLARS"               # wrong format
    },
    {
        "event_id": "evt_005",
        "event_type": "data_export",         # unexpected event type — possible schema drift
        "user_id": "usr_9999",
        "timestamp": "2024-01-15T11:00:00Z",
        "export_format": "parquet",
        "destination": "s3://internal-bucket/raw/"  # PII risk — internal path exposed
    },
]

# ── 4-step analysis chain for a single failed event ───────────────────────────

ANALYSIS_STEPS = [
    # Step 1: Parse and identify what broke
    """You are a data quality engineer. Analyze this failed Kafka event and identify all data quality issues.
List each issue on its own line as: ISSUE_TYPE: description
Issue types: NULL_REQUIRED_FIELD, INVALID_FORMAT, WRONG_TYPE, OUT_OF_RANGE, UNEXPECTED_VALUE, SCHEMA_DRIFT, SECURITY_RISK
Be specific — name the exact field and what is wrong with it.""",

    # Step 2: Classify severity and root cause
    """Given these data quality issues, classify each one:
- Severity: CRITICAL (blocks processing) / WARNING (degrades quality) / INFO (worth noting)
- Root cause: upstream_bug / bad_client / schema_change / infra_issue / unknown
Format each as: [SEVERITY] issue_description — root_cause
Then add one line: OVERALL_SEVERITY: CRITICAL/WARNING/INFO""",

    # Step 3: Recommend action
    """Given the severity classification of these issues, recommend the exact remediation action.
Choose one primary action:
- DROP: event is unrecoverable, discard
- REPAIR: specific field fix that can be automated
- REPROCESS: send back to source system to resend
- ESCALATE: needs human/engineering review
- MONITOR: benign but flag for trending

Format as:
ACTION: <action>
REASON: <one sentence why>
AUTO_FIX: <yes/no — can this be fixed programmatically>
FIX_SCRIPT: <if yes, one-line Python to fix it, else 'n/a'>""",

    # Step 4: Quality score and summary
    """Given the full analysis of this failed event (issues found, severity, recommended action), output:
QUALITY_SCORE: <0-100, where 100 is perfect, 0 is completely unprocessable>
EVENT_TYPE: <the event_type field value>
PRIMARY_ISSUE: <single most important issue in plain English, max 10 words>
ACTION: <DROP/REPAIR/REPROCESS/ESCALATE/MONITOR>
ONE_LINE_SUMMARY: <what happened and what to do, written for an ops team, max 20 words>""",

    # Step 5: Auto-fix script (only meaningful for REPROCESS events)
    """Given this analysis, generate a Python auto-fix function for this event.

The function must:
- Be named fix_event(event: dict) -> dict
- Take the original event dict as input
- Fix every field that can be programmatically corrected (normalize strings, fix types, set defaults)
- Leave fields that require human judgment unchanged
- Return the corrected event dict

Output ONLY the Python function — no explanation, no markdown fences, no other text.
If the event cannot be fixed programmatically (ACTION was ESCALATE or DROP), output exactly:
fix_event = None  # requires human review"""
]


def analyze_event(event: dict) -> dict:
    """Run one failed event through the analysis chain.
    Steps 1-4 always run. Step 5 (auto-fix) runs only for REPROCESS events.
    """
    event_json = json.dumps(event, indent=2)
    result = event_json

    print(f"\n{'─'*60}")
    print(f"Analyzing: {event['event_id']} ({event.get('event_type', 'unknown')})")

    # Steps 1-4: analysis, classification, recommendation, scoring
    for prompt in ANALYSIS_STEPS[:-1]:
        result = llm_call(f"{prompt}\n\nEvent data:\n{result}")

    # Parse Step 4 structured output
    lines = {line.split(":")[0].strip(): ":".join(line.split(":")[1:]).strip()
             for line in result.strip().split("\n") if ":" in line}

    action = lines.get("ACTION", "ESCALATE").strip()

    # Step 5: auto-fix — only for REPROCESS events (worth trying to fix programmatically)
    fix_script = None
    if action == "REPROCESS":
        fix_script = llm_call(f"{ANALYSIS_STEPS[-1]}\n\nEvent data:\n{result}")
        fix_script = fix_script.strip()
        print(f"  → Generated auto-fix script for {event['event_id']}")

    return {
        "event_id": event["event_id"],
        "quality_score": int(lines.get("QUALITY_SCORE", "0").split()[0]),
        "event_type": lines.get("EVENT_TYPE", event.get("event_type", "unknown")),
        "primary_issue": lines.get("PRIMARY_ISSUE", "unknown"),
        "action": action,
        "summary": lines.get("ONE_LINE_SUMMARY", ""),
        "fix_script": fix_script,
    }


def generate_dlq_report(results: list[dict]) -> str:
    """Final aggregation step — one LLM call to summarize all events."""
    results_text = "\n".join(
        f"- {r['event_id']} | score={r['quality_score']} | action={r['action']} | {r['summary']}"
        for r in results
    )

    report_prompt = f"""You are a data platform ops lead. Here are the results from analyzing {len(results)} failed events in the dead letter queue:

{results_text}

Write a concise ops report covering:
1. Overall DLQ health (avg quality score, % critical vs warning)
2. Top 3 root causes (what patterns are you seeing?)
3. Immediate actions needed (what should the on-call engineer do right now?)
4. Trend signal (is this a one-off or a systemic issue?)

Keep it under 150 words. Write for a technical ops team."""

    return llm_call(report_prompt)


# ── Main: run all events in parallel, then generate report ────────────────────

if __name__ == "__main__":
    print("=" * 60)
    print("DLQ ANALYZER — Processing 5 failed events")
    print("=" * 60)

    # Parallel: analyze all 5 events simultaneously
    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(analyze_event, event) for event in FAILED_EVENTS]
        results = [f.result() for f in futures]

    # Print per-event scores
    print(f"\n{'='*60}")
    print("INDIVIDUAL EVENT SCORES:")
    print(f"{'='*60}")
    for r in sorted(results, key=lambda x: x["quality_score"]):
        bar = "█" * (r["quality_score"] // 10) + "░" * (10 - r["quality_score"] // 10)
        print(f"{r['event_id']} [{bar}] {r['quality_score']:3d}/100  {r['action']:<10}  {r['primary_issue']}")

    avg_score = sum(r["quality_score"] for r in results) / len(results)
    print(f"\nAverage quality score: {avg_score:.0f}/100")

    # Print auto-fix scripts for REPROCESS events
    reprocess = [r for r in results if r["fix_script"]]
    if reprocess:
        print(f"\n{'='*60}")
        print("AUTO-FIX SCRIPTS (REPROCESS events):")
        print(f"{'='*60}")
        for r in reprocess:
            print(f"\n# Fix for {r['event_id']} — {r['primary_issue']}")
            print(r["fix_script"])

    # Final aggregation report
    print(f"\n{'='*60}")
    print("OPS REPORT:")
    print(f"{'='*60}")
    report = generate_dlq_report(results)
    print(report)
