# Seconds at each effective limit in /debug/state samples from FROM on, and p+d pairs on a worker.
# Usage: python limits.py FROM state.jsonl    FROM in UTC, e.g. 2026-12-16T10:00:00Z
import collections
import json
import sys

since, path = sys.argv[1], sys.argv[2]
at = collections.Counter()
n = pd = full = 0
with open(path) as f:
    for line in f:
        try:
            s = json.loads(line)
        except ValueError:
            continue
        # ISO times in UTC with a Z compare as strings.
        if s["at"] < since or not s.get("state"):
            continue
        n += 1
        st = s["state"]
        at[st["admission"]["effective_limit"]] += 1
        ws = st["workers"]
        for w in ws:
            b = w.get("by_class", {})
            pd += b.get("prefill", 0) >= 1 and b.get("decode", 0) >= 1
        full += sum(w["in_flight"] for w in ws) >= sum(w["cap"] for w in ws)
limits = ", ".join(f"{k}: {v} s" for k, v in sorted(at.items()))
print(f"samples {n}, effective limit {limits or 'none'}, p+d on a worker {pd}, pool full {full}")
