#!/bin/sh
set -eu

TOPIC="${KAFKA_TOPIC:-retail.orders.v1}"
BOOTSTRAP_SERVER="localhost:9092"
ATTEMPT=1
MAX_ATTEMPTS=30

echo "Waiting for Kafka at ${BOOTSTRAP_SERVER}..."

until docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --list >/dev/null 2>&1
do
  if [ "$ATTEMPT" -ge "$MAX_ATTEMPTS" ]; then
    echo "ERROR: Kafka did not become ready in time."
    docker compose logs --tail=80 kafka
    exit 1
  fi

  sleep 2
  ATTEMPT=$((ATTEMPT + 1))
done

echo "Ensuring topic exists: ${TOPIC}"

docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --create \
  --if-not-exists \
  --topic "$TOPIC" \
  --partitions 1 \
  --replication-factor 1

echo
docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --describe \
  --topic "$TOPIC"
