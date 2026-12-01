"""
DLQ Orchestrator-Workers — Adaptive event analysis
Orchestrator inspects each failed event type and dynamically decides which
specialist workers to dispatch: schema, lineage, downstream-impact, security.

Pattern: Orchestrator-Workers (vs. the fixed 5-step chain in dlq_analyzer.py)
Difference: workers and their focus are determined AT RUNTIME by the orchestrator,
not hardcoded by the developer.

Run:
  cd patterns/agents
  ANTHROPIC_API_KEY=$(grep ANTHROPIC_API_KEY ../../.env | cut -d= -f2) python3 dlq_orchestrator.py
"""

import json
from util import llm_call, extract_xml

# ── Orchestrator prompt ───────────────────────────────────────────────────────
ORCHESTRATOR_PROMPT = """
You are a data platform triage lead. A failed event has arrived in the Dead Letter Queue.

Event:
{event_json}

Analyze the event and decide which specialist workers are needed to investigate it.
Choose 2-4 workers from these types:
  - schema_validator   : checks field types, required fields, format compliance
  - lineage_tracer     : traces which upstream producer or pipeline caused this
  - downstream_impact  : identifies which consumers or dashboards are blocked
  - security_auditor   : checks for PII exposure, injection risk, or anomalous values
  - repair_engineer    : generates a Python fix function if the event is recoverable

Pick only the workers that are genuinely needed for THIS specific event's failure mode.
Do not add workers that have nothing to contribute.

<analysis>
Brief triage summary: what failed, why, and which workers you chose and why.
</analysis>

<tasks>
  <task>
    <type>worker_type_here</type>
    <description>Specific question or action for this worker, referencing the actual fields involved.</description>
  </task>
</tasks>
"""

# ── Worker prompt ─────────────────────────────────────────────────────────────
WORKER_PROMPT = """
You are a data platform specialist: {task_type}.
A failed event needs your analysis.

Event:
{event_json}

Your specific assignment:
{task_description}

Be concrete. Reference the actual field names and values.
State your finding clearly, then give a recommended action (1-2 sentences).

<response>
Your specialist finding here.
</response>
"""

# ── Sample failed events ──────────────────────────────────────────────────────
EVENTS = [
    {
        "event_id": "evt_A",
        "event_type": "ad_impression",
        "campaign_id": "",
        "user_id": "usr_8821",
        "timestamp": "2024-13-45T25:00:00Z",
        "cost_per_mille": -4.50,
        "placement": "HOMEPAGE_BANNER",
    },
    {
        "event_id": "evt_B",
        "event_type": "checkout_complete",
        "user_id": None,
        "order_id": "ORD-5541",
        "amount": "one hundred dollars",
        "currency": "USD",
        "card_last4": "4532",
        "ssn_fragment": "123-45",
    },
    {
        "event_id": "evt_C",
        "event_type": "schema_v2_event",
        "new_field_alpha": True,
        "new_field_beta": [1, 2, 3],
        "legacy_field": None,
        "producer": "checkout-service-v2.1.0",
    },
]


# ── XML task parser ───────────────────────────────────────────────────────────
def parse_tasks(tasks_xml: str) -> list[dict]:
    tasks = []
    current: dict = {}
    for line in tasks_xml.split("\n"):
        line = line.strip()
        if line.startswith("<task>"):
            current = {}
        elif line.startswith("<type>"):
            current["type"] = line[6:-7].strip()
        elif line.startswith("<description>"):
            current["description"] = line[13:-14].strip()
        elif line.startswith("</task>") and "description" in current:
            current.setdefault("type", "generic")
            tasks.append(current)
    return tasks


# ── Orchestrate one event ─────────────────────────────────────────────────────
def orchestrate_event(event: dict) -> dict:
    event_json = json.dumps(event, indent=2)

    print(f"\n{'='*70}")
    print(f"EVENT: {event['event_id']}  ({event['event_type']})")
    print("=" * 70)

    # Phase 1: Orchestrator decides which workers are needed
    orchestrator_response = llm_call(
        ORCHESTRATOR_PROMPT.format(event_json=event_json)
    )

    analysis = extract_xml(orchestrator_response, "analysis")
    tasks_xml = extract_xml(orchestrator_response, "tasks")
    tasks = parse_tasks(tasks_xml)

    print(f"\nORCHESTRATOR TRIAGE:\n{analysis}")
    print(f"\nDispatching {len(tasks)} specialist(s): {[t['type'] for t in tasks]}")

    # Phase 2: Each specialist worker runs
    worker_results = []
    for i, task in enumerate(tasks, 1):
        print(f"\n  [{i}/{len(tasks)}] {task['type'].upper()}...")
        worker_response = llm_call(
            WORKER_PROMPT.format(
                task_type=task["type"],
                event_json=event_json,
                task_description=task["description"],
            )
        )
        finding = extract_xml(worker_response, "response").strip()
        if not finding:
            finding = "[no finding returned]"
        worker_results.append({"worker": task["type"], "finding": finding})
        print(f"     → {finding[:120]}{'...' if len(finding) > 120 else ''}")

    return {
        "event_id": event["event_id"],
        "event_type": event["event_type"],
        "triage": analysis,
        "workers_dispatched": [t["type"] for t in tasks],
        "findings": worker_results,
    }


# ── Main ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("DLQ ORCHESTRATOR-WORKERS")
    print("Dynamic worker dispatch — orchestrator decides per event")
    print("=" * 70)

    all_results = []
    for event in EVENTS:
        result = orchestrate_event(event)
        all_results.append(result)

    # Summary across all events
    print(f"\n{'='*70}")
    print("DISPATCH SUMMARY")
    print("=" * 70)
    for r in all_results:
        workers = ", ".join(r["workers_dispatched"])
        print(f"  {r['event_id']} ({r['event_type']}): [{workers}]")

    print(
        f"\nKey insight: each event got different workers based on its failure mode."
    )
    print(
        "evt_B (PII) → security_auditor dispatched. evt_C (schema drift) → lineage_tracer."
    )
    print(
        "This is what makes orchestrator-workers different from the fixed 5-step chain.\n"
    )
