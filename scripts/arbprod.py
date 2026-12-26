"""arbprod.py BOOTSTRAP TOPIC START COUNT RATE USER PASS -> appends '<epoch> <seq>' to $DELIV_LOG for every ACKED record,
'<epoch> ERR <name>' for every failed one, as they happen (survives crashes). Prints a summary line at the end."""
import os, sys, time
from confluent_kafka import Producer
bs, topic, start, count, rate, user, pw = sys.argv[1:8]; start, count, rate = int(start), int(count), int(rate)
log = open(os.environ["DELIV_LOG"], "a", buffering=1)
p = Producer({"bootstrap.servers": bs, "security.protocol": "SASL_PLAINTEXT", "sasl.mechanisms": "PLAIN", "sasl.username": user, "sasl.password": pw,
              "message.timeout.ms": os.environ.get("MSG_TIMEOUT", "30000")})
ok = bad = 0; errs = {}
def cb(err, msg):
    global ok, bad
    if err is None: ok += 1; log.write(f"{time.time():.3f} {int(msg.value())}\n")
    else: bad += 1; errs[err.name()] = errs.get(err.name(), 0) + 1; log.write(f"{time.time():.3f} ERR {err.name()}\n")
nxt = time.time()
try:
    for i in range(count):
        while time.time() < nxt: p.poll(0.005)
        try: p.produce(topic, str(start + i).encode(), callback=cb)
        except Exception as ex: bad += 1; errs[type(ex).__name__] = errs.get(type(ex).__name__, 0) + 1
        nxt += 1.0 / rate; p.poll(0)
    p.flush(int(os.environ.get("FLUSH_TIMEOUT", "30")))
finally:
    print(f"PRODUCER bs={bs} seq {start}..{start+count-1} ok={ok} failed={bad} errs={errs}", flush=True)
