#!/bin/bash
# Creates every HookShield topic with explicit partitions and retention. Idempotent
# (--if-not-exists), so it runs on every `docker compose up`. Must match KafkaConfig.
set -euo pipefail
BS=kafka:9092
KT=/opt/kafka/bin/kafka-topics.sh
DAY=86400000

create() { # name partitions retention_ms
  "$KT" --bootstrap-server "$BS" --create --if-not-exists \
        --topic "$1" --partitions "$2" --replication-factor 1 \
        --config retention.ms="$3" --config min.insync.replicas=1
}

create webhook-inbound-raw        12 $((7 * DAY))
create webhook-dispatch-queue     12 $((7 * DAY))
create webhook-retry-1m            6 $((7 * DAY))
create webhook-retry-5m            6 $((7 * DAY))
create webhook-retry-15m           6 $((7 * DAY))
create webhook-dead-letter-queue   6 $((30 * DAY))
create webhook-parking-lot         3 $((30 * DAY))

"$KT" --bootstrap-server "$BS" --describe --exclude-internal | grep -E "^Topic:" | awk '{print $1, $2, $3, $4, $5, $6}'
echo "kafka-init: topics ready"
