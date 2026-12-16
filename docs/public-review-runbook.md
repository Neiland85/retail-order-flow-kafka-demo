# Public review runbook

This is a proposed reproducibility procedure, not a recorded successful execution of the full procedure. Use isolated synthetic infrastructure only.

## Source-level checks

From a clean checkout, record the commit SHA and execute:

```bash
git rev-parse HEAD
npm ci
npm run typecheck
npm run lint
npm test
npm run build
python3 -B -m unittest discover -s tests/security -v
```

## Infrastructure-backed checks

The reference Compose configuration binds Kafka to 127.0.0.1:9092 and PostgreSQL to 127.0.0.1:55432. If either port is occupied, stop; do not interrupt existing services. Use a new Compose project name and independent volumes. The credentials below are public synthetic development defaults from compose.yaml, not production credentials.

```bash
export COMPOSE_PROJECT_NAME="retail-review-$(date +%Y%m%d%H%M%S)"
export KAFKA_BROKERS=localhost:9092
export TEST_DATABASE_URL=postgresql://retail_app:retail_dev_password@127.0.0.1:55432/retail_orders_test

docker compose up -d --wait
docker compose ps
docker compose exec -T postgres createdb -U retail_app retail_orders_test
npm run test:integration
npm run test:resilience
```

Some integration tests create temporary databases and roles; others create isolated schemas and temporary Kafka resources. Never use shared infrastructure. See [test database helper](../test/helpers/test-database.ts), [runtime-policy test](../test/integration/runtime-policy.test.ts) and [topic lease helper](../test/helpers/test-topic-lease.ts).

To focus on RES-001:

```bash
npm run build
npm exec --offline -- vitest run --config vitest.resilience.config.ts test/resilience/kafka-crash-recovery.test.ts
```

Expected acceptance criteria: one persisted event, one persisted order, no additional order after re-delivery, final committed offset of 1. Record actual results, revision and environment; do not confuse expected with observed results.

When finished, `docker compose down` stops the selected review project and preserves volumes. Do not remove volumes unless their identity and intended destruction are confirmed.

## Full application demo

The launcher requires exactly one credential source, a restricted retail_runtime login and the local retail_orders database. It rejects the Compose administrative identity. Provision a fresh dedicated lab using the four migrations and both SQL policies, including restricted runtime and non-login payload verifier roles. See the [runtime policy regression](../test/integration/runtime-policy.test.ts) for the tested provisioning sequence.

Once provisioning is implemented and validated, create the topic with `npm run topic:create`, build, check the launcher using `node scripts/start-runtime.mjs --check`, run `npm start` and publish synthetic events with `npm run demo` in another terminal. Repeated fixed event IDs can produce duplicates on later runs.

Automated fresh-clone runtime bootstrap and full end-to-end demo validation remain pending. No production authorization is implied.
