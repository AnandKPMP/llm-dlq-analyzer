"""
Seed the dlq_inbox/ with sample failed events for testing.
Run: python3 seed_dlq.py
"""

import json
from pathlib import Path
from datetime import datetime

INBOX = Path(__file__).parent / "dlq_inbox"
INBOX.mkdir(exist_ok=True)

SAMPLE_EVENTS = [
    {
        "event_id": "evt_001",
        "event_type": "checkout_complete",
        "user_id": None,
        "timestamp": "2024-13-45T99:00:00Z",
        "amount": 149.99,
        "currency": "USD",
    },
    {
        "event_id": "evt_002",
        "event_type": "user_signup",
        "user_id": "usr_8821",
        "timestamp": "2024-01-15T08:30:00Z",
        "email": "not-an-email",
        "country": "XX",
        "referral_source": None,
    },
    {
        "event_id": "evt_003",
        "event_type": "ad_impression",
        "user_id": "usr_4492",
        "timestamp": "2024-01-15T09:15:00Z",
        "campaign_id": "",
        "impression_cost": -0.005,
        "placement": "feed",
    },
]

ts = datetime.now().strftime("%Y%m%d_%H%M%S")
out = INBOX / f"batch_{ts}.json"
out.write_text(json.dumps(SAMPLE_EVENTS, indent=2))
print(f"Seeded {len(SAMPLE_EVENTS)} events → {out}")
