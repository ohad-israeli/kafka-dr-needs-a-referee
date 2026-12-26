#!/usr/bin/env python3
"""Per-site lease agent (stdlib only, Python 3.9).

usage: arbiter_agent.py <site a|b>
env:   CONSUL=host:port,host:port,...   (local member first)   TTL=10  MARGIN=5  LOCKDELAY=5s  REMOTE_FENCE=0|1

The session has NO health checks and is bound to a neutral catalog node (dr-lease), not to the arbiter member it was created through:
by default Consul ties a session to that member's node, so stopping the member dropped the lease although the site was fine (measured in s6).
Role: whichever site holds the Consul lock `dr/leader` (through a session with a TTL) is ACTIVE and may stay writable.
- ACTIVE: renews its session every second. If it cannot renew for TTL-MARGIN seconds (its local deadline, shorter than
  the server-side expiry) it fences ITS OWN site with one wildcard DENY Write ACL. If the server says the session is gone
  (404) the lease is lost: fence and become a challenger. If renewals succeed again before the lease is lost it un-fences.
- CHALLENGER: keeps a session alive and tries to acquire the lock. Winning it, when the previous holder was the other
  site, means PROMOTE: (optionally fence the old site remotely, best effort) then `kafka-mirrors --failover` the unit topics.
The agent never talks to the other site's agent; only to the arbiter.
"""
import os, sys, time, json, base64, threading, subprocess, urllib.request, urllib.error

SITE = sys.argv[1]; OTHER = "b" if SITE == "a" else "a"
ENDPOINTS = os.environ["CONSUL"].split(",")
TTL = int(os.environ.get("TTL", "10")); MARGIN = float(os.environ.get("MARGIN", "5"))
LOCKDELAY = os.environ.get("LOCKDELAY", "5s"); REMOTE_FENCE = os.environ.get("REMOTE_FENCE", "0") == "1"
KEY, TOPICS_KEY, ADMIN = "dr/leader", "dr/topics", "/conf/admin.properties"
LEASE_NODE = "dr-lease"   # neutral catalog node: sessions bound to it do not depend on any arbiter member staying alive
LOG = open(f"/logs/agent-{SITE}.log", "a", buffering=1)

def log(ev, **kw):
    print(f"{time.time():.3f} {ev} " + " ".join(f"{k}={v}" for k, v in kw.items()), file=LOG, flush=True)

def call(method, path, body=None, timeout=0.8):
    """Try each arbiter member in turn. Server errors (5xx, e.g. 'No cluster leader') and timeouts try the next member."""
    last = None
    for ep in ENDPOINTS:
        try:
            req = urllib.request.Request(f"http://{ep}{path}", data=body, method=method)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            if e.code >= 500: last = f"{ep}:{e.code}"; continue
            return e.code, e.read().decode()
        except Exception as ex:
            last = f"{ep}:{type(ex).__name__}"
    raise ConnectionError(last)

def sh(cmd, timeout=40):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout); return r.returncode, (r.stdout + r.stderr)
    except subprocess.TimeoutExpired:
        return 124, "timeout"

def acl(site, op):  # op = --add | "--remove --force"
    return sh(f"kafka-acls --bootstrap-server site-{site}:9092 --command-config {ADMIN} {op} --deny-principal 'User:*' --operation Write --topic '*'")

state = {"fenced": False}
def fence(why):
    if state["fenced"]: return
    log("FENCE_START", why=why); rc, _ = acl(SITE, "--add"); state["fenced"] = (rc == 0)
    log("FENCED" if rc == 0 else "FENCE_FAILED", rc=rc)
def unfence():
    if not state["fenced"]: return
    rc, _ = acl(SITE, "--remove --force"); log("UNFENCED", rc=rc)
    if rc == 0: state["fenced"] = False

def topics():
    try:
        s, b = call("GET", f"/v1/kv/{TOPICS_KEY}?raw"); return b.strip() if s == 200 else ""
    except ConnectionError: return ""

def promote():
    t = topics()
    if REMOTE_FENCE:
        log("REMOTE_FENCE_START", target=f"site-{OTHER}")
        rc, _ = sh(f"timeout 12 kafka-acls --bootstrap-server site-{OTHER}:9092 --command-config {ADMIN} --add --deny-principal 'User:*' --operation Write --topic '*'", 20)
        log("REMOTE_FENCE_DONE", rc=rc)
    log("FAILOVER_START", topics=t)
    rc, out = sh(f"kafka-mirrors --bootstrap-server site-{SITE}:9092 --command-config {ADMIN} --failover --topics {t}", 90)
    first = t.split(",")[0]
    for _ in range(200):
        _, d = sh(f"kafka-mirrors --bootstrap-server site-{SITE}:9092 --command-config {ADMIN} --describe --links dr-link", 30)
        if f"Topic: {first}\t" not in d and f"Topic: {first} " not in d and f"Topic: {first}\n" not in d: break
        time.sleep(0.3)
    log("FAILOVER_DONE", rc=rc)

def main():
    sess = None; holding = False; last_ok = 0.0
    log("AGENT_START", site=SITE, ttl=TTL, margin=MARGIN, remote_fence=REMOTE_FENCE)
    while True:
        t0 = time.monotonic()
        try:
            if sess is None:
                call("PUT", "/v1/catalog/register", json.dumps({"Node": LEASE_NODE, "Address": "127.0.0.1"}).encode())
                s, b = call("PUT", "/v1/session/create", json.dumps({"Name": f"site-{SITE}", "TTL": f"{TTL}s", "Behavior": "release", "LockDelay": LOCKDELAY, "Checks": [], "Node": LEASE_NODE}).encode())
                if s == 200: sess = json.loads(b)["ID"]; log("SESSION_CREATED", id=sess[:8])
            if sess is not None:
                sent = time.monotonic()
                s, _ = call("PUT", f"/v1/session/renew/{sess}")
                if s == 404:
                    log("SESSION_LOST", holding=holding); sess = None
                    if holding: holding = False; fence("lease lost (session invalid)")
                elif s == 200:
                    if holding:
                        last_ok = sent
                        if state["fenced"]: unfence()
                    else:
                        try:
                            ps, pb = call("GET", f"/v1/kv/{KEY}?raw"); prev_holder = pb.strip() if ps == 200 else ""
                        except ConnectionError: prev_holder = None
                        if prev_holder is not None:
                            s2, b2 = call("PUT", f"/v1/kv/{KEY}?acquire={sess}", f"site-{SITE}".encode())
                            if s2 == 200 and b2.strip() == "true":
                                holding = True; last_ok = sent
                                log("LOCK_ACQUIRED", previous=prev_holder or "none")
                                # failover runs in the background so lease renewals continue while it is in progress
                                if prev_holder and prev_holder != f"site-{SITE}": threading.Thread(target=promote, daemon=True).start()
                else:
                    raise ConnectionError(f"status {s}")
        except ConnectionError as e:
            if holding and time.monotonic() - last_ok > TTL - MARGIN:
                fence(f"cannot renew for >{TTL-MARGIN:.0f}s ({e})")
        if holding and not state["fenced"] and last_ok and time.monotonic() - last_ok > TTL - MARGIN:
            fence("renewal overdue")
        time.sleep(max(0.0, 1.0 - (time.monotonic() - t0)))

main()
