#!/usr/bin/env bash
# Exercise only the broker inside this project's synthetic Compose environment.
set -eu -o pipefail
if [[ $# != 1 || ${1:-} != --isolated-dev ]]; then
  echo 'This starts Kafka and PostgreSQL. On an isolated development host, run: bash scripts/check-dev.sh --isolated-dev' >&2
  exit 2
fi
cd "$(dirname "$0")/.."
for attempt in 1 2 3; do
  if docker compose pull --policy missing; then
    break
  else
    pull_status=$?
  fi
  if (( attempt == 3 )); then
    exit "$pull_status"
  fi
  delay=$((attempt * 10))
  echo "Image pull failed on attempt $attempt of 3. Retrying in ${delay}s." >&2
  sleep "$delay"
done
docker compose up -d --wait --pull never
docker compose exec -T postgres psql -U ctms -d ctms -v ON_ERROR_STOP=1 -c 'SELECT 1'
topics() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 "$@"
}
for category in master.account master.customer_individual master.customer_corporate fact.transactions fact.features fact.related_parties; do
  case "$category" in
    master.*) partitions=6; config=(--config cleanup.policy=compact);;
    fact.*) partitions=12; config=(--config cleanup.policy=delete --config retention.ms=604800000);;
  esac
  topics --create --if-not-exists --topic "ctms.$category" --partitions "$partitions" --replication-factor 1 "${config[@]}"
  description=$(topics --describe --topic "ctms.$category")
  grep -Eq "PartitionCount:[[:space:]]*$partitions([[:space:]]|$)" <<< "$description"
done
