#!/usr/bin/env bash
# Real network faults between "locations", done on the box with iptables (DOCKER-USER chain), both directions, all ports.
#   A = site-a consul-a agent-a      B = site-b consul-b agent-b      W = consul-w (witness)
# The client container (pyc) and tools are in no location: they keep reaching both sites, like clients on each side would.
#   netfault.sh cut A B | netfault.sh isolate A | netfault.sh heal | netfault.sh status | netfault.sh probe <from> <to-host:port>
set -e
members() { case $1 in A) echo "site-a consul-a agent-a";; B) echo "site-b consul-b agent-b";; W) echo "consul-w";; esac; }
ipof() { docker inspect -f '{{(index .NetworkSettings.Networks "dr").IPAddress}}' "$1"; }
drop() { sudo iptables -I DOCKER-USER -s "$1" -d "$2" -m comment --comment arbfault -j DROP; }
cutlink() { for x in $(members $1); do for y in $(members $2); do ix=$(ipof $x); iy=$(ipof $y); drop $ix $iy; drop $iy $ix; done; done; echo "CUT $1 <-> $2 at $(date +%s.%N | cut -c1-14)"; }
case $1 in
  cut) cutlink $2 $3;;
  isolate) for o in A B W; do [ $o != $2 ] && cutlink $2 $o; done;;
  heal) sudo iptables -S DOCKER-USER | grep arbfault | sed 's/^-A/-D/' | while read -r r; do sudo iptables $r; done; echo "HEALED at $(date +%s.%N | cut -c1-14)";;
  status) sudo iptables -S DOCKER-USER | grep -c arbfault | sed 's/^/arbfault rules: /';;
  probe) docker exec "$2" bash -c "timeout 2 bash -c '</dev/tcp/${3%:*}/${3#*:}' 2>/dev/null && echo OPEN || echo BLOCKED";;
esac
