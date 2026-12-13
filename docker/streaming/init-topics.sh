#!/bin/bash
set -euo pipefail
bin=/opt/kafka/bin
for topic in mp_connect_configs mp_connect_offsets mp_connect_status; do
  "$bin/kafka-topics.sh" --bootstrap-server kafka-cdc:9092 --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 1 \
    --config cleanup.policy=compact --config retention.ms=-1
done
"$bin/kafka-topics.sh" --bootstrap-server kafka-cdc:9092 --create --if-not-exists \
  --topic cdc.core.payment_txn --partitions 1 --replication-factor 1 \
  --config cleanup.policy=delete --config retention.ms=259200000 \
  --config retention.bytes=1073741824 --config segment.bytes=67108864 \
  --config segment.ms=3600000
# --if-not-exists never reconciles an existing wrong topic: fail instead of changing it.
for topic in mp_connect_configs mp_connect_offsets mp_connect_status cdc.core.payment_txn; do
  info=$("$bin/kafka-topics.sh" --bootstrap-server kafka-cdc:9092 --describe --topic "$topic")
  echo "$info"
  [[ "$info" == *'PartitionCount: 1'* && "$info" == *'ReplicationFactor: 1'* ]]
  if [[ "$topic" == cdc.core.payment_txn ]]; then
    [[ "$info" == *'cleanup.policy=delete'* && "$info" == *'retention.ms=259200000'* && "$info" == *'retention.bytes=1073741824'* ]]
  else
    [[ "$info" == *'cleanup.policy=compact'* && "$info" == *'retention.ms=-1'* ]]
  fi
done
