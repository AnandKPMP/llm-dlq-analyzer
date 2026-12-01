"""
Prompt Chaining — Basic Workflow Example
Run: uv run python patterns/agents/my_chain_example.py
"""

from util import llm_call

# ── 1. Define one prompt per transformation step ──────────────────────────────

data_processing_steps = [
    "Extract only the numerical values and their context from this text. Format each on a new line as 'value: context'. Each value should appear exactly once — no duplicates.",
    "Convert all numerical values to percentages where applicable (multiply decimals by 100, add % sign). Keep the same format.",
    "Sort all lines in descending order by the numerical value.",
    "Format the sorted data as a markdown table with columns: Metric | Value | Context",
]

# ── 2. Define the chain function ───────────────────────────────────────────────

def chain(input: str, prompts: list[str]) -> str:
    result = input
    for i, prompt in enumerate(prompts, 1):
        print(f"\n{'='*50}")
        print(f"Step {i}: {prompt[:60]}...")
        result = llm_call(f"{prompt}\nInput: {result}")
        print(result)
    return result

# ── 3. Provide the raw input ───────────────────────────────────────────────────

report = """
Q3 Performance Summary:
Our customer satisfaction score rose to 92 points this quarter,
while revenue grew 0.45 compared to last quarter. The team achieved
a 0.98 on-time delivery rate and reduced error rates by 0.23.
Customer acquisition costs dropped to $45 per customer, and
our NPS score hit 67 points.
"""

# ── 4. Run it ──────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("Running 4-step prompt chain on Q3 report...\n")
    final = chain(report, data_processing_steps)
    print(f"\n{'='*50}")
    print("FINAL OUTPUT:")
    print(final)
