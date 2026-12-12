"""Deterministic storage governance regression tests."""

import copy
import importlib.util
import unittest
from pathlib import Path

from test_deployment_gate import IsolatedTestCase

ROOT = Path(__file__).resolve().parents[2]

SPEC = importlib.util.spec_from_file_location(
    "deployment_storage_under_test",
    ROOT / "scripts/security/deployment_storage.py"
)

storage = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(storage)


class StorageGovernanceTests(IsolatedTestCase):

    def setUp(self):
        super().setUp()

        self.volume = {
            "Name": "synthetic-volume",
            "Driver": "local",
            "Scope": "local",
            "Options": {}
        }

        self.mounts = [
            {
                "Destination": "/data",
                "Name": "synthetic-volume",
                "Source": "/synthetic/data",
                "Type": "volume",
                "RW": True
            },
            {
                "Destination": "/config",
                "Name": "synthetic-config",
                "Source": "/synthetic/config",
                "Type": "volume",
                "RW": False
            }
        ]

        self.metadata = {
            "cluster.id": "synthetic-cluster",
            "node.id": "1",
            "directory.id": "synthetic-directory",
            "version": "1"
        }

    def test_authorized_volume(self):
        storage.validate_volume(
            self.volume, "synthetic-volume"
        )

    def test_unexpected_volume_name(self):
        with self.assertRaisesRegex(
            RuntimeError, "^Volume name mismatch$"
        ):
            storage.validate_volume(
                self.volume, "other-volume"
            )

    def test_unsafe_volume_configuration(self):
        for field, value in (
            ("Driver", "other-driver"),
            ("Scope", "global"),
            ("Options", {"device": "/synthetic/path"})
        ):
            with self.subTest(field=field):
                candidate = copy.deepcopy(self.volume)
                candidate[field] = value

                with self.assertRaisesRegex(
                    RuntimeError,
                    "^Unexpected volume driver or mount options$"
                ):
                    storage.validate_volume(
                        candidate, "synthetic-volume"
                    )

    def test_authorized_consumers(self):
        storage.validate_users(
            ["consumer-b", "consumer-a"],
            ["consumer-a", "consumer-b"]
        )

    def test_missing_or_unexpected_consumers(self):
        for consumers in (
            [],
            ["other-consumer"],
            ["consumer-a", "other-consumer"]
        ):
            with self.subTest(consumers=consumers), self.assertRaisesRegex(
                RuntimeError,
                "^Unexpected volume consumers$"
            ):
                storage.validate_users(
                    consumers, ["consumer-a"]
                )

    def test_equivalent_mounts_in_different_order(self):
        storage.validate_mounts(
            list(reversed(self.mounts)),
            self.mounts
        )

    def test_mount_identity_drift(self):
        for field, value in (
            ("Source", "/synthetic/other"),
            ("Name", "other-volume"),
            ("Destination", "/other-data"),
            ("RW", False),
            ("Type", "bind")
        ):
            with self.subTest(field=field):
                candidate = copy.deepcopy(self.mounts)
                candidate[0][field] = value

                with self.assertRaisesRegex(
                    RuntimeError,
                    "^Runtime mount identity mismatch$"
                ):
                    storage.validate_mounts(
                        candidate, self.mounts
                    )

    def test_valid_storage_properties(self):
        self.assertEqual(
            storage.properties(
                "# Synthetic storage metadata\n"
                "\n"
                "cluster.id=synthetic-cluster\n"
                "node.id=1\n"
                "version=1\n"
            ),
            {
                "cluster.id": "synthetic-cluster",
                "node.id": "1",
                "version": "1"
            }
        )

    def test_malformed_or_duplicate_properties(self):
        for content in (
            "invalid-property\n",
            "node.id=1\nnode.id=2\n"
        ):
            with self.subTest(content=content), self.assertRaisesRegex(
                RuntimeError,
                "^Invalid storage metadata$"
            ):
                storage.properties(content)

    def test_stable_storage_metadata(self):
        storage.validate_metadata(
            self.metadata,
            copy.deepcopy(self.metadata),
            "synthetic-cluster",
            1
        )

    def test_cluster_identity_drift(self):
        for side in ("before", "after"):
            with self.subTest(side=side):
                before = copy.deepcopy(self.metadata)
                after = copy.deepcopy(self.metadata)

                target = before if side == "before" else after
                target["cluster.id"] = "other-cluster"

                with self.assertRaisesRegex(
                    RuntimeError,
                    "^Storage cluster identity mismatch$"
                ):
                    storage.validate_metadata(
                        before, after, "synthetic-cluster", 1
                    )

    def test_node_identity_drift(self):
        for side in ("before", "after"):
            with self.subTest(side=side):
                before = copy.deepcopy(self.metadata)
                after = copy.deepcopy(self.metadata)

                target = before if side == "before" else after
                target["node.id"] = "2"

                with self.assertRaisesRegex(
                    RuntimeError,
                    "^Storage node identity mismatch$"
                ):
                    storage.validate_metadata(
                        before, after, "synthetic-cluster", 1
                    )

    def test_directory_or_version_metadata_drift(self):
        for key in ("directory.id", "version"):
            for remove in (False, True):
                with self.subTest(key=key, remove=remove):
                    candidate = copy.deepcopy(self.metadata)

                    if remove:
                        candidate.pop(key)
                    else:
                        candidate[key] = "unexpected-value"

                    with self.assertRaisesRegex(
                        RuntimeError,
                        "Storage metadata changed:"
                    ):
                        storage.validate_metadata(
                            self.metadata, candidate,
                            "synthetic-cluster", 1
                        )


if __name__ == "__main__":
    unittest.main()
