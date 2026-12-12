import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from deployment_gate import execute_gate, verify_configuration
from deployment_storage import verify_storage

KEYS = (
    "CLARITY_KAFKA_IMAGE",
    "CLARITY_KAFKA_VOLUME",
    "CLARITY_KAFKA_CLUSTER_ID",
)

PROJECT = "retail-order-flow-kafka-demo"
NAMESPACE = "clarity-sec005-local-closure-v1"
IDENTITY = "clarity-sec005-lab"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def run(*args, env=None, data=None):
    result = subprocess.run(
        args, env=env, input=data, capture_output=True,
        text=True, timeout=90, check=False
    )
    require(
        result.returncode == 0,
        f"Command failed: {args[0]} {args[1]}"
    )
    return result.stdout.strip()


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def inspect(kind, reference):
    return json.loads(
        run("docker", kind, "inspect", reference)
    )[0]


def verify(args):
    directory = args.closure
    statement = directory / "final-closure-attestation.json"
    public_key = directory / "evidence_ed25519.pub"

    fingerprint = run(
        "ssh-keygen", "-E", "sha256", "-lf", str(public_key)
    ).split()[1]

    require(
        fingerprint == args.fingerprint,
        "Untrusted signing fingerprint"
    )

    fields = public_key.read_text().split()
    require(fields[0] == "ssh-ed25519", "Invalid public key")

    with tempfile.TemporaryDirectory() as temporary:
        allowed = Path(temporary) / "allowed_signers"
        allowed.write_text(
            f'{IDENTITY} namespaces="{NAMESPACE}" '
            f'{fields[0]} {fields[1]}\n'
        )

        run(
            "ssh-keygen", "-Y", "verify",
            "-f", str(allowed), "-I", IDENTITY,
            "-n", NAMESPACE, "-s", str(statement) + ".sig",
            data=statement.read_text()
        )

    policy = json.loads(statement.read_text())

    require(
        policy["status"] == "LOCAL_BROKER_CHANGE_ACCEPTED"
        and policy["productionAuthorized"] is False,
        "Invalid authorization scope"
    )

    require(
        datetime.now(UTC)
        < datetime.fromisoformat(policy["riskAcceptanceExpiresAt"]),
        "Risk acceptance expired"
    )

    signed_override = Path(policy["composeOverride"])
    evidence_root = directory.parent.resolve(strict=True)

    require(
        signed_override.is_absolute(),
        "Invalid signed override path"
    )

    override = (
        evidence_root
        / signed_override.parent.name
        / signed_override.name
    )

    require(
        override.resolve(strict=True) == override
        and override.parent.parent == evidence_root,
        "Override outside authorized evidence root"
    )

    require(
        sha(override) == policy["composeOverrideSha256"],
        "Authorized override integrity mismatch"
    )

    policy = dict(policy, composeOverride=str(override))

    authorized = json.loads(override.read_text())

    expected = {
        "CLARITY_KAFKA_IMAGE": (
            authorized["services"]["kafka"]["image"]
        ),
        "CLARITY_KAFKA_VOLUME": policy["activeVolume"],
        "CLARITY_KAFKA_CLUSTER_ID": (
            authorized["services"]["kafka"]["environment"]["CLUSTER_ID"]
        ),
    }

    require(
        args.profile.stat().st_mode & 0o077 == 0,
        "Unsafe profile permissions"
    )

    values = {}

    for line in args.profile.read_text().splitlines():
        key, separator, value = line.partition("=")
        require(
            separator and key in KEYS and key not in values,
            "Invalid profile entry"
        )
        values[key] = value

    for key in KEYS:
        require(
            values.get(key) == expected[key],
            f"Unauthorized profile value: {key}"
        )

    require(
        values[KEYS[1]] != policy["rollbackVolume"],
        "Rollback volume selected"
    )

    require(
        inspect("image", values[KEYS[0]])["Id"]
        == policy["candidateImageId"],
        "Kafka image identity mismatch"
    )

    inspect("volume", policy["activeVolume"])
    inspect("volume", policy["rollbackVolume"])

    require(
        not run("docker", "ps", "-q", "--filter",
                "volume=" + policy["rollbackVolume"]),
        "Rollback volume unexpectedly active"
    )

    environment = {
        key: value for key, value in os.environ.items()
        if key not in KEYS and not key.startswith("COMPOSE_")
    }

    compose = [
        "docker", "compose",
        "--project-directory", str(args.repo),
        "-p", PROJECT,
        "--env-file", str(args.profile),
        "-f", str(args.repo / "compose.yaml")
    ]

    config = json.loads(run(
        *compose, "config", "--format", "json",
        env=environment
    ))

    kafka = config["services"]["kafka"]

    require(
        kafka["image"] == expected[KEYS[0]]
        and kafka.get("pull_policy") == "never"
        and "build" not in kafka
        and kafka["environment"]["CLUSTER_ID"] == expected[KEYS[2]],
        "Unsafe effective Kafka configuration"
    )

    mounts = kafka["volumes"]

    require(
        len(mounts) == 1
        and mounts[0]["type"] == "volume"
        and mounts[0]["target"] == "/var/lib/kafka/data"
        and mounts[0].get("volume", {}).get("nocopy") is True,
        "Unsafe Kafka mount configuration"
    )

    volume = config["volumes"][mounts[0]["source"]]

    require(
        volume.get("external") is True
        and volume["name"] == policy["activeVolume"],
        "Effective volume identity mismatch"
    )

    require(
        len(kafka["ports"]) == 1
        and kafka["ports"][0]["host_ip"] == "127.0.0.1"
        and str(kafka["ports"][0]["published"]) == "9092"
        and kafka["ports"][0]["target"] == 9092
        and kafka["ports"][0]["protocol"] == "tcp",
        "Unsafe Kafka port configuration"
    )

    containers = {}

    for service in ("kafka", "postgres"):
        container = inspect("container", run(
            *compose, "ps", "-q", service, env=environment
        ))

        containers[service] = container
        state = container["State"]

        require(
            state["Running"]
            and state.get("Health", {}).get("Status") == "healthy",
            f"Unhealthy service: {service}"
        )

        if service == "kafka":
            require(
                container["Image"] == policy["candidateImageId"],
                "Unexpected running Kafka image"
            )

            require(
                any(
                    mount.get("Name") == policy["activeVolume"]
                    and mount["Destination"] == "/var/lib/kafka/data"
                    and mount["RW"] is True
                    for mount in container["Mounts"]
                ),
                "Unexpected running Kafka storage"
            )

    verify_storage(policy, config, containers, run, inspect)

    verify_configuration(
        policy, config, args.repo, environment, run
    )

    require(
        inspect("image", config["services"]["postgres"]["image"])["Id"]
        == containers["postgres"]["Image"],
        "PostgreSQL image reference mismatch"
    )

    print("SIGNED AUTHORIZATION: PASS")
    print("RISK ACCEPTANCE: VALID")
    print("IMAGE IDENTITY: PASS")
    print("STORAGE IDENTITY: PASS")
    print("EFFECTIVE CONFIGURATION: PASS")
    print("ACTIVE SERVICES: HEALTHY")
    print("DEPLOYMENT IDENTITY GUARD: PASS")
    return compose, environment


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--closure", type=Path, required=True)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--fingerprint", required=True)
    parser.add_argument("--action", choices=("check", "reconcile"),
                        default="check")

    try:
        args = parser.parse_args()
        execute_gate(args.action, verify, args, run)
    except (
        RuntimeError,
        OSError,
        ValueError,
        KeyError,
        subprocess.SubprocessError,
    ) as error:
        raise SystemExit(f"BLOCKED: {error}")
