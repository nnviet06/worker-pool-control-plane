# Counts /debug/state samples by what runs side by side on one worker: p+p, d+d, p+d,
# both workers busy, and the pool full. Usage: python pairs.py state.jsonl ...
import json
import sys

for path in sys.argv[1:]:
    n = pp = dd = pd = both = full = 0
    with open(path) as f:
        for line in f:
            try:
                s = json.loads(line)
            except ValueError:
                continue
            n += 1
            ws = s["workers"]
            for w in ws:
                b = w.get("by_class", {})
                p, d = b.get("prefill", 0), b.get("decode", 0)
                pp += p >= 2
                dd += d >= 2
                pd += p >= 1 and d >= 1
            both += all(w["in_flight"] > 0 for w in ws)
            full += sum(w["in_flight"] for w in ws) >= sum(w["cap"] for w in ws)
    print(f"{path.replace(chr(92), '/').split('/')[-1]}: samples {n}, p+p {pp}, d+d {dd}, "
          f"p+d {pd}, both busy {both}, pool full {full}")
