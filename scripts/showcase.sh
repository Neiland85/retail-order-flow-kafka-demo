#!/usr/bin/env bash
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

REVISION="$(git rev-parse HEAD)"

test -z "$(git status --porcelain --untracked-files=all)"

PROJECT="clarity-showcase-$(date +%Y%m%d%H%M%S)-$$"
LAB="$(mktemp -d "${TMPDIR:-/tmp}/clarity-showcase.XXXXXXXX")"

OWNED=0
COMPLETED=0
STAGE="preflight"

dc() {
  docker compose \
    --project-name "$PROJECT" \
    --env-file /dev/null \
    -f "$LAB/compose.yaml" \
    -f "$LAB/compose.isolated.yaml" \
    "$@" </dev/null
}

verify_empty_project() {
  local containers volumes networks

  containers="$(docker ps -aq \
    --filter "label=com.docker.compose.project=$PROJECT")" || return 1

  volumes="$(docker volume ls -q \
    --filter "label=com.docker.compose.project=$PROJECT")" || return 1

  networks="$(docker network ls -q \
    --filter "label=com.docker.compose.project=$PROJECT")" || return 1

  test -z "$containers" &&
  test -z "$volumes" &&
  test -z "$networks"
}

cleanup() {
  local result=$?

  trap - EXIT
  set +e

  if [ "$OWNED" = "1" ]; then
    if dc down --volumes && verify_empty_project
    then
      printf '\nTemporary resources cleanup: PASS\n'
    else
      printf '\nTemporary resources cleanup: FAIL\n'
      result=1
    fi
  fi

  rm -rf -- "$LAB"

  if [ "$COMPLETED" != "1" ]; then
    printf '\nIncomplete stage: %s\n' "$STAGE"
    result=1
  fi

  if [ "$result" = "0" ]; then
    printf '\n=== ENGINEERING SHOWCASE: PASS ===\n'
  else
    printf '\n=== ENGINEERING SHOWCASE: FAIL ===\n'
  fi

  exit "$result"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf '\n=== CLARITY ENGINEERING SHOWCASE ===\n'
printf 'Source revision: %s\n' "$REVISION"
printf 'Isolated project: %s\n' "$PROJECT"

git show HEAD:compose.yaml > "$LAB/compose.yaml"

cat > "$LAB/compose.isolated.yaml" <<'YAML'
services:
  kafka:
    ports: !reset []

  postgres:
    ports: !reset []
    network_mode: "service:kafka"
    command: ["postgres", "-p", "55432"]
    environment:
      PGPORT: "55432"
    healthcheck:
      test:
        - CMD-SHELL
        - 'pg_isready -p 55432 -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'
YAML

verify_empty_project

dc config --format json > "$LAB/effective.json"

node --input-type=module - "$LAB/effective.json" "$PROJECT" <<'JS'
import fs from 'node:fs';
import assert from 'node:assert/strict';

const config = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const project = process.argv[3];

assert.deepEqual(
  Object.keys(config.services).sort(),
  ['kafka', 'postgres'],
);

for (const service of Object.values(config.services)) {
  assert.equal((service.ports ?? []).length, 0);
  assert.notEqual(service.network_mode, 'host');
  assert.notEqual(service.privileged, true);

  for (const mount of service.volumes ?? []) {
    assert.equal(mount.type, 'volume');
    assert.ok(config.volumes[mount.source]);
  }
}

assert.equal(config.services.kafka.image, 'apache/kafka:4.1.0');
assert.equal(config.services.postgres.image, 'postgres:17');
assert.equal(config.services.postgres.network_mode, 'service:kafka');

for (const resource of [
  ...Object.values(config.volumes),
  ...Object.values(config.networks),
]) {
  assert.notEqual(resource.external, true);
  assert.ok(resource.name.startsWith(`${project}_`));
}

console.log('Infrastructure isolation: PASS');
JS

printf '\n--- LOCAL IMAGE IDENTITIES ---\n'

for IMAGE in \
  apache/kafka:4.1.0 \
  postgres:17 \
  node:22.23.3-bookworm \
  python:3.11.14-slim-bookworm
do
  printf '%s | ' "$IMAGE"
  docker image inspect --format '{{.Id}}' "$IMAGE"
done

STAGE="infrastructure-start"
OWNED=1

dc up -d \
  --wait \
  --wait-timeout 180 \
  --pull never \
  --no-build

KAFKA_ID="$(dc ps -q kafka)"
POSTGRES_ID="$(dc ps -q postgres)"

test -n "$KAFKA_ID"
test -n "$POSTGRES_ID"

for ID in "$KAFKA_ID" "$POSTGRES_ID"
do
  test "$(docker inspect \
    --format '{{index .Config.Labels "com.docker.compose.project"}}' \
    "$ID")" = "$PROJECT"
done

STAGE="database-provisioning"

dc exec -T --interactive=false postgres \
  createdb -p 55432 -U retail_app retail_orders_test

DATABASE="$(dc exec -T --interactive=false postgres \
  psql -p 55432 -U retail_app \
  -d retail_orders_test -Atc 'SELECT current_database();')"

test "$DATABASE" = "retail_orders_test"

printf '\nDedicated test database: PASS\n'

STAGE="typescript-validation"

git archive --format=tar "$REVISION" |
docker run \
  --rm \
  --interactive \
  --pull=never \
  --name "$PROJECT-node" \
  --label "com.docker.compose.project=$PROJECT" \
  --network "container:$KAFKA_ID" \
  --workdir /lab \
  --env CI=true \
  --env KAFKA_BROKERS=127.0.0.1:9092 \
  --env TEST_DATABASE_URL=postgresql://retail_app:retail_dev_password@127.0.0.1:55432/retail_orders_test \
  node:22.23.3-bookworm \
  sh -ec '
    tar -xf -

    node --version
    npm --version

    test "$(node --version)" = "v22.23.3"
    test "$(npm --version)" = "10.9.9"

    npm ci --ignore-scripts --no-audit --no-fund

    npm --offline --ignore-scripts run typecheck
    npm --offline --ignore-scripts run lint
    npm --offline --ignore-scripts run test
    npm --offline --ignore-scripts run build

    npm --offline --ignore-scripts run test:integration
    npm --offline --ignore-scripts run test:resilience

    printf "\nTypeScript engineering validation: PASS\n"
  '

STAGE="python-validation"

git archive --format=tar "$REVISION" |
docker run \
  --rm \
  --interactive \
  --pull=never \
  --name "$PROJECT-python" \
  --label "com.docker.compose.project=$PROJECT" \
  --workdir /lab \
  --env PYTHONDONTWRITEBYTECODE=1 \
  python:3.11.14-slim-bookworm \
  sh -ec '
    tar -xf -

    python --version
    test "$(python --version)" = "Python 3.11.14"

    python -m pip install \
      --disable-pip-version-check \
      --no-deps \
      --only-binary=:all: \
      -r requirements-security-dev.txt

    test "$(ruff --version)" = "ruff 0.17.7"

    ruff check --no-fix --no-cache \
      scripts/security tests/security

    python -B -m unittest discover \
      -s tests/security -v

    printf "\nPython engineering validation: PASS\n"
  '

STAGE="source-integrity"

test "$(git rev-parse HEAD)" = "$REVISION"
test -z "$(git status --porcelain --untracked-files=all)"

COMPLETED=1

printf '\nSource integrity: PASS\n'
printf 'Production authorization: NOT GRANTED\n'
