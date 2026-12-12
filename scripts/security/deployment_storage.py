import hashlib
import json
import tarfile
from pathlib import Path, PurePosixPath


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1048576), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_volume(volume, name):
    require(volume["Name"] == name, "Volume name mismatch")
    require(
        volume["Driver"] == "local"
        and volume["Scope"] == "local"
        and not volume.get("Options"),
        "Unexpected volume driver or mount options"
    )


def validate_users(observed, expected):
    require(
        set(observed) == set(expected),
        "Unexpected volume consumers"
    )


def validate_mounts(observed, expected):
    require(
        sorted(observed, key=lambda m: m["Destination"])
        == sorted(expected, key=lambda m: m["Destination"]),
        "Runtime mount identity mismatch"
    )


def properties(content):
    result = {}

    for line in content.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue

        key, separator, value = line.partition("=")

        require(separator and key not in result,
                "Invalid storage metadata")

        result[key] = value

    return result


def validate_metadata(before, after, cluster, node):
    require(
        before.get("cluster.id") == cluster
        and after.get("cluster.id") == cluster,
        "Storage cluster identity mismatch"
    )

    require(
        before.get("node.id") == str(node)
        and after.get("node.id") == str(node),
        "Storage node identity mismatch"
    )

    for key in ("directory.id", "version"):
        if key in before:
            require(
                before[key] == after.get(key),
                f"Storage metadata changed: {key}"
            )


def signed_runtime(policy, directory):
    manifest = directory / "SHA256SUMS"

    require(
        sha(manifest)
        == policy["evidenceManifests"][directory.name],
        "Deployment manifest integrity mismatch"
    )

    filename = "runtime-after.json"

    matches = [
        line.split("  ", 1)[0]
        for line in manifest.read_text().splitlines()
        if line.endswith("  " + filename)
    ]

    path = directory / filename

    require(
        len(matches) == 1 and sha(path) == matches[0],
        "Signed runtime evidence mismatch"
    )

    return json.loads(path.read_text())


def verify_storage(policy, config, containers, run, inspect):
    directory = Path(policy["composeOverride"]).parent
    expected = signed_runtime(policy, directory)

    kafka = containers["kafka"]
    postgres = containers["postgres"]

    for service, container in containers.items():
        require(
            container["Image"] == expected[service]["imageId"],
            f"Unexpected {service} image"
        )

        validate_mounts(
            container["Mounts"],
            expected[service]["mounts"]
        )

    active = policy["activeVolume"]
    rollback = policy["rollbackVolume"]

    pg_mounts = [
        mount for mount in expected["postgres"]["mounts"]
        if mount["Destination"] == "/var/lib/postgresql/data"
    ]

    require(
        len(pg_mounts) == 1
        and pg_mounts[0]["Type"] == "volume"
        and pg_mounts[0]["RW"] is True,
        "PostgreSQL storage evidence incomplete"
    )

    pg_volume = pg_mounts[0]["Name"]

    require(
        len({active, rollback, pg_volume}) == 3,
        "Storage isolation mismatch"
    )

    configured_pg = config["services"]["postgres"]["volumes"]

    require(
        len(configured_pg) == 1
        and configured_pg[0]["type"] == "volume"
        and configured_pg[0]["target"] == "/var/lib/postgresql/data"
        and not configured_pg[0].get("read_only", False)
        and config["volumes"][configured_pg[0]["source"]]["name"]
        == pg_volume,
        "Unsafe PostgreSQL storage configuration"
    )

    for name, users in (
        (active, [kafka["Id"]]),
        (rollback, []),
        (pg_volume, [postgres["Id"]])
    ):
        validate_volume(inspect("volume", name), name)

        observed = run(
            "docker", "ps", "-a", "--no-trunc", "-q",
            "--filter", "volume=" + name
        ).splitlines()

        validate_users(observed, users)

    backup = directory / "final-predeployment-storage.tar"

    require(
        sha(backup) == policy["finalBackupSha256"],
        "Recovery backup integrity mismatch"
    )

    with tarfile.open(backup, "r:*") as archive:
        members = [
            member for member in archive.getmembers()
            if PurePosixPath(member.name) == PurePosixPath("meta.properties")
        ]

        require(
            len(members) == 1 and members[0].isfile(),
            "Backup storage metadata unavailable"
        )

        with archive.extractfile(members[0]) as stream:
            before = properties(stream.read().decode())

    after = properties(run(
        "docker", "exec", kafka["Id"],
        "cat", "/var/lib/kafka/data/meta.properties"
    ))

    settings = config["services"]["kafka"]["environment"]

    validate_metadata(
        before, after,
        settings["CLUSTER_ID"],
        settings["KAFKA_NODE_ID"]
    )

    print("SIGNED STORAGE BASELINE: PASS")
    print("KAFKA STORAGE METADATA: PASS")
    print("POSTGRESQL STORAGE IDENTITY: PASS")
    print("EXCLUSIVE VOLUME CONSUMERS: PASS")
    print("ROLLBACK BACKUP INTEGRITY: PASS")
