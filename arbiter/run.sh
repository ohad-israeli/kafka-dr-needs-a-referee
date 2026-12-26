#!/usr/bin/env bash
# Arbiter scenarios.  usage: ./run.sh <s1|s2|s3|s4|s5a|s5b|s6|s6b>   (Linux host: faults are iptables rules)
cd "$(dirname "$0")"
T() { docker exec tools bash -c ". /scripts/common.sh; $*"; }
e() { date +%s.%N | cut -c1-14; }
CA="consul-a:8500,consul-b:8500,consul-w:8500"; CB="consul-b:8500,consul-a:8500,consul-w:8500"
waitlog() { for i in $(seq 1 $(( $3 * 2 ))); do grep -q "$2" "$1" 2>/dev/null && return 0; sleep 0.5; done; return 1; }
startagent() { # site consul-list remote-fence
  docker exec -d -e CONSUL=$2 -e TTL=10 -e MARGIN=5 -e LOCKDELAY=5s -e REMOTE_FENCE=$3 agent-$1 python3 /arb/arbiter_agent.py $1; }
prod() { # name site start count rate
  docker exec pyc sh -c "rm -f /tmp/$1.*"; docker exec -d pyc sh -c "DELIV_LOG=/tmp/$1.deliv MSG_TIMEOUT=30000 FLUSH_TIMEOUT=60 python /s/arbprod.py site-$2:9092 $TOPIC $3 $4 $5 tenant-a ta-secret > /tmp/$1.out 2>&1"; }
setup() { # remote_fence_for_agent_b
  ./netfault.sh heal >/dev/null; docker start consul-a >/dev/null 2>&1; docker restart -t 0 agent-a agent-b >/dev/null
  : > logs/agent-a.log; : > logs/agent-b.log; chmod 666 logs/*.log
  for s in a b; do T "kafka-acls --bootstrap-server site-$s:9092 --command-config \$ADMIN --remove --force --deny-principal 'User:*' --operation Write --topic '*'" >/dev/null 2>&1; done
  T "kafka-topics --bootstrap-server site-a:9092 --command-config \$ADMIN --create --topic $TOPIC --partitions 3 --replication-factor 1" >/dev/null 2>&1
  T "kafka-mirrors --bootstrap-server site-b:9092 --command-config \$ADMIN --create --mirror-topic $TOPIC --link dr-link" >/dev/null 2>&1; sleep 2
  for s in a b; do T "kafka-acls --bootstrap-server site-$s:9092 --command-config \$ADMIN --add --allow-principal User:tenant-a --operation Write --operation Describe --topic $TOPIC" >/dev/null 2>&1; done
  docker exec consul-w consul kv delete dr/leader >/dev/null 2>&1; docker exec consul-w consul kv put dr/topics $TOPIC >/dev/null
  startagent a $CA 0; waitlog logs/agent-a.log LOCK_ACQUIRED 30 || { echo "agent-a never got the lock"; exit 1; }
  startagent b $CB $1; waitlog logs/agent-b.log SESSION_CREATED 30 || { echo "agent-b has no session"; exit 1; }
}
collect() { for f in deliv out; do docker cp pyc:/tmp/pa.$f results/$NAME.pa.$f 2>/dev/null; docker cp pyc:/tmp/px.$f results/$NAME.px.$f 2>/dev/null; docker cp pyc:/tmp/pb.$f results/$NAME.pb.$f 2>/dev/null; done; }
recover() { # repair site-a after a failover that happened while site-a kept its own copy
  echo "== recovery on site-a: remove fence, preview, truncate-and-restore"
  T "kafka-acls --bootstrap-server site-a:9092 --command-config \$ADMIN --remove --force --deny-principal 'User:*' --operation Write --topic '*'" >/dev/null 2>&1
  T "kafka-mirrors --bootstrap-server site-a:9092 --command-config \$ADMIN --truncate-and-restore --link dr-link --topics $TOPIC --validate-only --include-partition-data" 2>&1 | tail -4 | cut -c1-200
  T "kafka-mirrors --bootstrap-server site-a:9092 --command-config \$ADMIN --truncate-and-restore --link dr-link --topics $TOPIC" 2>&1 | tail -2 | cut -c1-200; sleep 5
  for s in a b; do echo -n "end offsets site-$s: "; T "kafka-get-offsets --bootstrap-server site-$s:9092 --command-config \$ADMIN --topic $TOPIC" 2>&1 | sed -E 's/.*:([0-9]+)$/\1/' | paste -sd+ - | bc 2>/dev/null || true; T "kafka-get-offsets --bootstrap-server site-$s:9092 --command-config \$ADMIN --topic $TOPIC" 2>&1 | tr '\n' ' '; echo; done
}
run() { # name topic fault-cmd heal-cmd observe-seconds remote_fence
  NAME=$1; TOPIC=$2-$(date +%H%M%S); FAULT=$3; HEAL=$4; OBS=$5; RF=${6:-0}
  echo "##### scenario $NAME  topic=$TOPIC  remote_fence=$RF"; docker exec pyc sh -c "rm -f /tmp/pa.* /tmp/px.* /tmp/pb.*"; rm -f results/$NAME.p*; setup $RF
  echo "arbiter members: $(docker exec consul-w consul operator raft list-peers 2>&1 | awk 'NR>1{printf "%s=%s ",$1,$4}')"
  prod pa a 1 1300 20; sleep 10
  CUT=$(e); echo "fault at $CUT: $FAULT"; eval "$FAULT"
  for i in $(seq 1 $OBS); do
    sleep 1
    if [ -z "$PROMOTED" ] && grep -q "FAILOVER_DONE" logs/agent-b.log; then PROMOTED=$(e); echo "site-b promoted at +$(python3 -c "print(round($PROMOTED-$CUT,1))")s"
       prod px a 500000 100 20; prod pb b 200000 200 20; fi
  done
  echo "heal: $HEAL"; eval "$HEAL"; sleep 20
  for f in pa px pb; do for i in $(seq 1 60); do docker exec pyc sh -c "grep -q PRODUCER /tmp/$f.out 2>/dev/null || ! [ -f /tmp/$f.out ]" && break; sleep 1; done; done
  collect; echo "== producers"; for f in pa px pb; do [ -f results/$NAME.$f.out ] && { echo -n "$f: "; grep PRODUCER results/$NAME.$f.out | cut -c1-260; }; done
  echo "== agent-a log"; cat logs/agent-a.log; echo "== agent-b log"; cat logs/agent-b.log
  python3 analyze.py $CUT $NAME
  echo "arbiter members after: $(docker exec consul-w consul operator raft list-peers 2>&1 | awk 'NR>1{printf "%s=%s ",$1,$4}')"
  if [ -z "$PROMOTED" ]; then echo "== no failover happened; end offsets after heal (replication should have caught up):"
    for s in a b; do echo -n "site-$s: "; T "kafka-get-offsets --bootstrap-server site-$s:9092 --command-config \$ADMIN --topic $TOPIC" 2>&1 | tr '\n' ' '; echo; done; fi
  [ -n "$PROMOTED" ] && [ "$RECOVER" = 1 ] && recover
}
PROMOTED=""; RECOVER=${RECOVER:-0}
case $1 in
  s1) RECOVER=1 run s1 arb1 "./netfault.sh isolate A" "./netfault.sh heal" 50;;
  s2) run s2 arb2 "./netfault.sh cut A B" "./netfault.sh heal" 40;;
  s3) run s3 arb3 "./netfault.sh cut W A; ./netfault.sh cut W B" "./netfault.sh heal" 40;;
  s4) RECOVER=1 run s4 arb4 "./netfault.sh cut A B; ./netfault.sh cut W A; ./netfault.sh cut W B" "./netfault.sh heal" 40;;
  s5a) RECOVER=1 run s5a arb5a "docker stop -t 0 agent-a" "true" 50 0;;
  s5b) RECOVER=1 run s5b arb5b "docker stop -t 0 agent-a" "true" 50 1;;
  s6) run s6 arb6 "docker stop -t 0 consul-a" "docker start consul-a" 40;;
  s6b) run s6b arb6b 'L=$(docker exec consul-w consul operator raft list-peers | awk "/leader/{print \$1}"); echo "stopping arbiter LEADER $L"; docker stop -t 0 $L' "docker start consul-a consul-b consul-w" 40;;
esac
