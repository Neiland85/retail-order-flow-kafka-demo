import copy
import json
import tempfile
from pathlib import Path


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def assert_equivalent(approved, effective):
    expected = copy.deepcopy(approved)

    kafka = expected["services"]["kafka"]
    kafka["pull_policy"] = "never"

    for mount in kafka["volumes"]:
        if mount["target"] == "/var/lib/kafka/data":
            mount["source"] = "kafka_data"

    expected["volumes"]["kafka_data"] = (
        expected["volumes"].pop("sec005_candidate_data")
    )

    require(
        expected == effective,
        "Effective configuration differs from signed baseline"
    )


def verify_configuration(policy, effective, repo, env, run):
    original = run(
        "git", "-C", str(repo), "show",
        policy["gitCommit"] + ":compose.yaml"
    )

    with tempfile.TemporaryDirectory() as directory:
        baseline = Path(directory) / "compose.yaml"
        baseline.write_text(original + "\n")

        approved = json.loads(run(
            "docker", "compose",
            "--project-directory", str(repo),
            "-p", "retail-order-flow-kafka-demo",
            "--env-file", "/dev/null",
            "-f", str(baseline),
            "-f", policy["composeOverride"],
            "config", "--format", "json",
            env=env
        ))

    assert_equivalent(approved, effective)

    print("FULL CONFIGURATION EQUIVALENCE: PASS")


def execute_gate(action, verify, args, run):
    require(
        action in ("check", "reconcile"),
        "Unsupported deployment action"
    )

    compose, environment = verify(args)

    if action == "check":
        print("DEPLOYMENT GATE CHECK: PASS")
        print("RUNTIME ACTION: NONE")
        return

    run(
        *compose,
        "up", "-d",
        "--no-recreate",
        "--no-build",
        "--pull", "never",
        env=environment
    )

    verify(args)

    print("GOVERNED RECONCILIATION: PASS")
