#!/usr/bin/env python3
"""RINGLINE-56 arms: ringline TLS memory tier at 4 values, control vs treatment
bins, each rep shuffled on its own (seed 56). Run from bk/cachebench."""
import json, random, re, subprocess, sys
sys.path.insert(0, "rack")
import study
CTX = "01a23e97-0c6d-7088-8562-f507969fc5ec"
BINS = {"ctl": "bins-rl56ctl.tgz", "pw": "bins-rl56a.tgz"}
dry = "--dry-run" in sys.argv
base = [c for c in study.cells() if c["runtime"] == "ringline" and c["tls"] == "1"
        and c["tier"] == "memory" and c["value"] in ("256", "4096", "65536", "1048576")]
cells = [{**c, "bins": b, "label": f"rl56{k}-{c['label']}"} for c in base for k, b in BINS.items()]
rng = random.Random(56)
arms = []
for rep in range(4):
    order = cells[:]; rng.shuffle(order)
    arms += [{**c, "rack": "rack-rl55b.tgz", "label": f"r{rep}-{c['label']}"} for c in order]
json.dump(arms, open("/tmp/rl56/arms-rl56.json", "w"), indent=1)
print(f"# {len(cells)} cells x 4 reps = {len(arms)} arms")
for arm in arms:
    cmd = ["systemslab", "submit", "rack/arm.toml", "--context", CTX]
    for k, v in arm.items():
        cmd += ["-p", f"{k}={v}"]
    if dry:
        print(arm["label"]); continue
    r = subprocess.run(cmd, capture_output=True, text=True)
    m = re.search(r"[0-9a-f]{8}-[0-9a-f-]{27}", r.stdout + r.stderr)
    print(arm["label"], m.group(0) if m else f"FAILED {r.stderr.strip()[:200]}", flush=True)
