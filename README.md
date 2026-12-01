# LLM-Powered Dead Letter Queue Analyzer

An Anthropic Claude-based batch processor that automatically analyzes failed Kafka/Flink events, scores data quality, and generates Python auto-fix scripts for recoverable events.

Built on top of the [Anthropic Cookbook](https://github.com/anthropics/anthropic-cookbook) agentic patterns.

---

## Why this exists

In high-throughput data platforms (Kafka + Flink), failed events get parked in a **Dead Letter Queue (DLQ)**. Traditional approaches use hardcoded validation rules — but rules can't explain *why* an event failed, classify root cause, or generate a fix.

This project uses Claude to:
- **Analyze** each failed event across 5 dimensions (issues → severity → action → score → fix)
- **Score** data quality 0–100 per event
- **Generate Python fix functions** for REPROCESS-eligible events
- **Produce an ops report** summarizing patterns and immediate actions
- **Schedule** batch runs every 5 minutes, watching a folder for new events

---

## Architecture

```
Kafka/Flink hot path  →  schema validation, type casting, dedup (fast rules)
                               ↓ failed events
                         DLQ / S3 (JSON files)
                               ↓
                    dlq_processor.py (every 5 min)
                               ↓
              ThreadPoolExecutor — all events in parallel
                               ↓
              analyze_event() — 5-step LLM chain per event
              ┌─────────────────────────────────────┐
              │ Step 1: Identify issues              │
              │ Step 2: Classify severity + cause    │
              │ Step 3: Recommend action             │
              │ Step 4: Quality score 0-100          │
              │ Step 5: Auto-fix script (REPROCESS)  │
              └─────────────────────────────────────┘
                               ↓
              generate_ops_report() — single aggregation call
                               ↓
              dlq_reports/ — timestamped JSON + text report
              Alert if avg score < 50
```

**Key design decision:** LLMs are NOT in the Flink hot path. They run async on a sample/batch, keeping latency and cost bounded while adding reasoning the rules can't provide.

---

## Agentic patterns demonstrated

| Pattern | Where used |
|---|---|
| **Prompt chaining** | 5 sequential steps per event — each step's output is the next step's input |
| **Parallelization** | All events analyzed simultaneously via `ThreadPoolExecutor` |
| **Conditional branching** | Step 5 (auto-fix) only fires for `REPROCESS` events |
| **Aggregation** | Final ops report synthesizes all individual event analyses |

---

## Project structure

```
patterns/agents/
├── dlq_processor.py     # Scheduler + batch runner (main entry point)
├── dlq_analyzer.py      # One-shot analyzer (5 events hardcoded, good for testing)
├── seed_dlq.py          # Generates sample failed events into dlq_inbox/
├── util.py              # llm_call() + extract_xml() helpers
├── dlq_inbox/           # Drop .json files here — processor picks them up
├── dlq_processed/       # Files archived here after processing
└── dlq_reports/         # Timestamped reports written here
```

---

## Quickstart

**1. Install dependencies**
```bash
pip install anthropic schedule
```

**2. Set your API key**
```bash
echo "ANTHROPIC_API_KEY=sk-ant-..." > ../../.env
```

**3. Seed sample events**
```bash
python3 seed_dlq.py
```

**4. Run the processor**
```bash
ANTHROPIC_API_KEY=$(grep ANTHROPIC_API_KEY ../../.env | cut -d= -f2) python3 dlq_processor.py
```

The processor runs immediately on start, then every 5 minutes. Drop any `.json` file into `dlq_inbox/` to trigger processing on the next cycle.

---

## Event format

Drop any JSON file (single event or array) into `dlq_inbox/`:

```json
[
  {
    "event_id": "evt_001",
    "event_type": "checkout_complete",
    "user_id": null,
    "timestamp": "2024-13-45T99:00:00Z",
    "amount": 149.99,
    "currency": "USD"
  }
]
```

---

## Sample output

```
DLQ PROCESSOR — 20261130_140642
============================================================
  Found 3 event(s) to process...

  SCORES:
  evt_001 [█░░░░░░░░░]  15/100  REPROCESS   Null user_id and corrupt timestamp
  evt_003 [██░░░░░░░░]  25/100  ESCALATE    Empty campaign_id, negative cost
  evt_002 [███████░░░]  70/100  REPAIR      Invalid email and country code

  Avg quality: 37/100
  ⚠️  ALERT: Quality below threshold (50) — investigate immediately

AUTO-FIX SCRIPTS (REPROCESS events):

# evt_001
def fix_event(event: dict) -> dict:
    import copy
    fixed = copy.deepcopy(event)
    # normalize event_type casing
    fixed["event_type"] = fixed["event_type"].lower()
    # leave user_id and timestamp — require source resend
    return fixed

OPS REPORT:
Avg quality 37/100 — poor. 67% critical. Root causes: missing producer-side
validation (null user_id, empty campaign_id) and upstream geo-lookup bug (country "XX").
Immediate: escalate evt_003 for campaign attribution, request resend for evt_001.
Systemic — patterns repeat across event types.
```

---

## Extending to production

| Local (this project) | Production swap-in |
|---|---|
| `dlq_inbox/` folder | Kafka consumer on dead letter topic, or S3 `list_objects` |
| `dlq_processed/` folder | S3 archive prefix or Kafka offset commit |
| `dlq_reports/` folder | Write to DynamoDB / BigQuery / Slack webhook |
| `schedule` library | Airflow DAG, AWS EventBridge, or Kubernetes CronJob |
| `ThreadPoolExecutor` | Ray or Celery for distributed processing at scale |

The core logic (`analyze_event`, `generate_ops_report`) is provider-agnostic — only the I/O layer changes.

---

## Connection to real data platform work

This pattern directly maps to production infrastructure at companies running large-scale event pipelines:

- **Aurora Zero-ETL**: CDC events from MySQL → Aurora can produce schema violations caught in DLQ
- **Ads data platforms**: Impression/click events with invalid campaign IDs or negative costs are common DLQ patterns
- **Data quality monitoring**: LLM-generated quality scores enable trending and SLA alerting beyond binary pass/fail

---

## Requirements

- Python 3.9+
- `anthropic` SDK
- `schedule` library
- Anthropic API key (get one at [console.anthropic.com](https://console.anthropic.com))
