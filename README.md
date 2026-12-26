# Kafka DR Needs a Referee

Two Kafka sites joined by Cluster Linking, and a three-member Consul arbiter that decides which site may take writes. This repo cuts the network under a live producer and measures what happens.

Write-ups: [Kafka DR Needs a Referee](https://ohad-israeli.github.io/projects/kafka-dr-needs-a-referee) (business story) and [We Cut the Network Under a Live Kafka Producer. Here's What the Lease Did](https://ohad-israeli.github.io/projects/kafka-dr-lease-network-cut) (deep dive).

## What this demonstrates

- A **write lease** held in Consul (one member in each site, one in a third location) decides which Kafka site is ACTIVE. A site that cannot renew its lease fences itself, before the other site is allowed to take over.
- The standby site takes over **one topic at a time** with `kafka-mirrors --failover`, only after it wins the lease.
- Real faults (iptables cuts between locations, a stopped agent, a stopped arbiter member) with a producer running, and a script that counts every write acked on the old site after the failover.

```
 producer ─► site-a (ACTIVE) ══ cluster link ══► site-b (mirror topic, read-only)
                │ renew lease every 1s                  │ tries to acquire the lock
                ▼                                       ▼
        consul-a ◄──── Raft quorum (3 members) ────► consul-b        consul-w (witness)
   cannot renew for 5s ─► DENY Write ACL on its own site      lock won ─► failover the topic
```

## Quick start

Needs a **Linux host** with Docker, `sudo` (the faults are `iptables` rules in `DOCKER-USER`) and about 4 GB of free memory. Images: `confluentinc/cp-server:8.3.2` (Confluent Platform; the lab ran on the default trial license, no license key configured), `hashicorp/consul:1.19`.

```bash
docker compose up -d --build            # site-a, site-b, tools, pyc
docker exec tools /scripts/00-link.sh   # bidirectional cluster link "dr-link"
cd arbiter && docker compose up -d      # consul-a/b/w + agent-a/b
./run.sh s1                             # site A isolated from B and the witness
```

Each scenario prints the agent logs, a timeline relative to the fault, and the safety counts. Scenarios: `s1` site A isolated, `s2` A–B link cut, `s3` witness cut off, `s4` every link cut, `s5a` agent dies (site stays up), `s5b` same with `REMOTE_FENCE`, `s6` one arbiter member stopped, `s6b` the arbiter leader stopped. Output of the measured runs is in `arbiter/results/`.

## The key idea

The agent holds a Consul lock through a session with **no health checks**, bound to a **neutral catalog node**, not to the arbiter member it connected through. It renews every second and fences its own site if it cannot renew for `TTL - MARGIN` seconds (5 s of a 10 s TTL), which is earlier than the server expires the lease. See `arbiter/arbiter_agent.py`.

## What's where

| Path | What it is |
|---|---|
| `docker-compose.yml` | Two single-node KRaft sites (SASL/PLAIN, ACLs on), a tools container, a Python client |
| `conf/`, `scripts/00-link.sh` | Link configs and the script that creates the bidirectional link |
| `scripts/arbprod.py` | Producer that logs every ack and every error with a timestamp |
| `arbiter/docker-compose.yml`, `consul.json` | Three Consul servers and one agent container per site |
| `arbiter/arbiter_agent.py` | The lease agent (Python standard library only) |
| `arbiter/netfault.sh` | Cuts and heals links between locations with iptables |
| `arbiter/run.sh`, `analyze.py` | Scenarios and the timeline / safety report |
| `arbiter/results/` | Captured output of the runs described in the write-up |

## Troubleshooting

- **`agent-a never got the lock`**: the three Consul servers need a few seconds to elect a leader after `docker compose up`. Check `docker exec consul-w consul operator raft list-peers`, then rerun.
- **Fence takes about 3 s to apply**: the agent calls `kafka-acls` (a JVM start). This is part of the measured fence time.
- **`netfault.sh` hangs or cuts nothing**: it needs passwordless `sudo` and a Linux host with the `DOCKER-USER` chain. Run `./netfault.sh heal` to remove every rule it added.
- **`Permission denied` writing `logs/agent-*.log`**: the agents run as a container user; `run.sh` does `chmod 666 logs/*.log` after truncating. Do the same if you start an agent by hand.

## Limits

One Docker host, single-node Kafka sites, one topic, no real WAN latency or clock skew. Read the "Things to pay attention to" sections of the write-ups before taking numbers from here.

## License

MIT, see `LICENSE`.
