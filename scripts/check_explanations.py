"""Validate every numeric claim in the saved MCP-assisted hotspot notes."""

import argparse
import json
import re
from pathlib import Path
import pandas as pd

p = argparse.ArgumentParser()
p.add_argument("--output", required=True)
a = p.parse_args()
root = Path(a.output)
artifact = json.loads((root / "mcp_explanations.json").read_text())
run = json.loads((root / "atlas_export/run.json").read_text())
if artifact["run_id"] != run["run_id"]:
    raise AssertionError("Explanation source run differs")
rank = pd.read_parquet(root / "rankings.parquet").set_index("section_id")
count = 0
max_error = 0.0
for note in artifact["explanations"]:
    row = rank.loc[note["section_id"]]
    if note["Name"] != row.Name:
        raise AssertionError("Station name differs")
    allowed = set()
    for claim in note["claims"]:
        field = claim["field"]
        source = float(row[field])
        error = abs(source - float(claim["value"]))
        max_error = max(max_error, error)
        if error > 1e-8:
            raise AssertionError("Numeric source mismatch: " + field)
        if field == "recurrence":
            display = f"{source*100:.1f}"
        elif field == "mean_episode_min":
            display = f"{source:.1f}"
        elif field == "mean_episode_count":
            display = f"{source:.2f}"
        elif field in ["mean_congested_flow", "expected_days"]:
            display = f"{source:,.0f}"
        else:
            display = str(int(source))
        if display != claim["display"]:
            raise AssertionError("Display rounding differs: " + field)
        allowed.add(display)
        count += 1
    # Station names such as MAIN 1 have already matched the source metadata.
    numeric_text = note["text"].replace(note["Name"], "")
    for number in re.findall(r"(?<![A-Za-z0-9])\d[\d,]*(?:\.\d+)?", numeric_text):
        if number not in allowed:
            raise AssertionError("Unverified number in explanation: " + number)
report = {
    "sections_checked": len(artifact["explanations"]),
    "numeric_claims_checked": count,
    "numeric_source_tolerance": 1e-8,
    "max_numeric_source_error": max_error,
    "unverified_numeric_tokens": 0,
    "run_id": run["run_id"],
    "scope": "Checks numerical facts and displayed rounding. Descriptive interpretation was reviewed separately; no cause is inferred.",
}
(root / "explanation_verification.json").write_text(json.dumps(report, indent=2))
print(json.dumps(report))
