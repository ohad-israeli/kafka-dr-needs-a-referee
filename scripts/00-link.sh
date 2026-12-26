#!/usr/bin/env bash
# Create the bidirectional link (same name on both sides) and verify it from each side.
set -euo pipefail; . /scripts/common.sh
for s in a b; do
  kafka-cluster-links --bootstrap-server $(bs $s) --command-config $ADMIN \
    --create --link dr-link --config-file /conf/link-$s.properties \
    --consumer-group-filters-json-file /conf/groups.json || true
done
for s in a b; do echo "== site-$s"; kafka-cluster-links --bootstrap-server $(bs $s) --command-config $ADMIN --list; done
