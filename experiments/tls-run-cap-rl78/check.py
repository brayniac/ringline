#!/usr/bin/env python3
"""Gate check for RINGLINE-78 arms: for each `<n> <label> <experiment id>`
line in a submitted file, fetch server.log and report whether the
registered pool was in use (PREDICTIONS.md, "Gate").

    check.py submitted.txt [fetch-dir]
"""
import os, re, subprocess, sys
out = sys.argv[2] if len(sys.argv) > 2 else "/tmp/rl78-fetch"
for line in open(sys.argv[1]):
    f = line.split()
    if len(f) < 3 or line.startswith("#"):
        continue
    label, eid = f[1], f[2]
    d = os.path.join(out, label); os.makedirs(d, exist_ok=True)
    st = subprocess.run(["systemslab", "experiment", "show", eid], capture_output=True, text=True).stdout
    state = re.search(r"State:\s+(\S+)", st)
    p = os.path.join(d, "server.log")
    if not os.path.exists(p):
        ls = subprocess.run(["systemslab", "artifact", "list", "--experiment", eid, "-H", "-f", "id", "-f", "name"],
                            capture_output=True, text=True).stdout
        ids = [l.split()[0] for l in ls.splitlines() if l.split()[1:2] == ["server.log"]]
        if ids:
            subprocess.run(["systemslab", "artifact", "download", "-q", "--artifact", ids[0], "-o", p])
    if not os.path.exists(p):
        print(label, eid, state.group(1) if state else "?", "NO server.log"); continue
    s = open(p, errors="replace").read()
    reg = re.search(r"^tls_send_zc_registered=(\S+)", s, re.M)
    off = "tls_send_zc_registered turned off" in s
    last = [l for l in s.splitlines() if l.startswith("submit_mid_pass ")]
    kv = dict(x.split("=", 1) for x in last[-1].split()[1:] if "=" in x) if last else {}
    zc, fx = int(kv.get("tls_send_zc", 0)), int(kv.get("tls_send_zc_fixed", 0))
    want_reg = not re.search(r"rl78u\d+", label)
    ok = (reg and reg.group(1) == "true" and not off and zc > 0 and fx == zc) if want_reg \
        else (zc > 0 and fx == 0)
    print(label, eid, state.group(1) if state else "?", f"registered={reg.group(1) if reg else None}",
          f"turned_off={off}", f"tls_send_zc={zc}", f"tls_send_zc_fixed={fx}", "VALID" if ok else "INVALID")
