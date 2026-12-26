#!/usr/bin/env python3
"""analyze.py <cut_epoch> <name>   -> timeline relative to the fault + safety counts, from agent logs and producer delivery logs."""
import sys, os
cut = float(sys.argv[1]); name = sys.argv[2]
def events(site):
    r = []
    for l in open(f"logs/agent-{site}.log"):
        p = l.rstrip("\n").split(" ", 2)
        if len(p) >= 2: r.append((float(p[0]), p[1], p[2] if len(p) > 2 else ""))
    return r
A, B = events("a"), events("b")
def first(evs, name, after=None, contains=None):
    for t, n, rest in evs:
        if n == name and (after is None or t >= after) and (contains is None or contains in rest): return t
rel = lambda t: "-" if t is None else f"{t-cut:+.1f}s"
print(f"--- timeline relative to the fault ({name}) ---")
fa = first(A, "FENCE_START", cut); fd = first(A, "FENCED", cut); lost = first(A, "SESSION_LOST", cut)
acq = first(B, "LOCK_ACQUIRED", cut, "previous=site-a"); fs = first(B, "FAILOVER_START", cut); fb = first(B, "FAILOVER_DONE", cut)
unf = first(A, "UNFENCED", cut)
for label, t in [("site-a agent: fence started", fa), ("site-a agent: fence applied", fd), ("site-a agent: server says session lost", lost), ("site-a agent: un-fenced again", unf),
                 ("site-b agent: lock acquired", acq), ("site-b agent: failover started", fs), ("site-b agent: failover done", fb)]:
    print(f"  {label:<42} {rel(t)}")
def acks(path):
    r = []
    if os.path.exists(path):
        for l in open(path):
            p = l.split()
            if len(p) == 2 and p[1] != "ERR": r.append((float(p[0]), int(p[1])))
    return r
pa = acks(f"results/{name}.pa.deliv")
print(f"--- writes accepted by site-a (producer in site-a's location, records acked: {len(pa)}) ---")
if pa:
    print(f"  acked after the fault                      {sum(1 for t,_ in pa if t>cut)}")
    if fd:  print(f"  acked after the fence was applied          {sum(1 for t,_ in pa if t>fd)}")
    if fb:  print(f"  acked AFTER site-b finished failover       {sum(1 for t,_ in pa if t>fb)}   <-- must be 0 for no split-brain")
    print(f"  last ack on site-a                         {rel(max(t for t,_ in pa))}")
errs = []
pth = f"results/{name}.pa.deliv"
if os.path.exists(pth):
    for l in open(pth):
        q = l.split()
        if len(q) == 3 and q[1] == "ERR": errs.append((float(q[0]), q[2]))
if errs: print(f"  failed writes on site-a                    {len(errs)}, first at {rel(errs[0][0])} ({errs[0][1]})")
