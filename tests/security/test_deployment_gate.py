"""Deterministic deployment governance regression tests."""

import copy
import importlib.util
import io
import json
import subprocess
import unittest
from contextlib import ExitStack, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, call, patch

ROOT = Path(__file__).resolve().parents[2]
MODULE = ROOT / "scripts/security/deployment_gate.py"

SPEC = importlib.util.spec_from_file_location(
    "deployment_gate_under_test", MODULE
)

gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)

DRIFT_ERROR = (
    "Effective configuration differs from signed baseline"
)


def approved_configuration():
    return {
        "name": "synthetic-laboratory",
        "services": {
            "kafka": {
                "image": "synthetic-kafka:approved",
                "environment": {
                    "CLUSTER_ID": "synthetic-cluster"
                },
                "ports": [
                    {
                        "host_ip": "127.0.0.1",
                        "target": 9092,
                        "published": "9092",
                        "protocol": "tcp"
                    }
                ],
                "volumes": [
                    {
                        "type": "volume",
                        "source": "sec005_candidate_data",
                        "target": "/var/lib/kafka/data",
                        "volume": {"nocopy": True}
                    }
                ],
                "restart": "no"
            },
            "postgres": {
                "image": "synthetic-postgres:approved",
                "volumes": [
                    {
                        "type": "volume",
                        "source": "postgres_data",
                        "target": "/var/lib/postgresql/data"
                    }
                ]
            }
        },
        "volumes": {
            "sec005_candidate_data": {
                "name": "synthetic-approved-kafka-volume",
                "external": True
            },
            "postgres_data": {
                "name": "synthetic-postgres-volume"
            }
        }
    }


def effective_configuration():
    config = approved_configuration()

    config["services"]["kafka"]["pull_policy"] = "never"

    config["services"]["kafka"]["volumes"][0]["source"] = (
        "kafka_data"
    )

    config["volumes"]["kafka_data"] = (
        config["volumes"].pop("sec005_candidate_data")
    )

    return config


def reverse_keys(value):
    if isinstance(value, dict):
        return {
            key: reverse_keys(item)
            for key, item in reversed(list(value.items()))
        }

    if isinstance(value, list):
        return [reverse_keys(item) for item in value]

    return value


class IsolatedTestCase(unittest.TestCase):

    def setUp(self):
        contexts = ExitStack()
        self.addCleanup(contexts.close)

        contexts.enter_context(
            patch.object(
                subprocess,
                "Popen",
                side_effect=AssertionError(
                    "External process execution is forbidden"
                )
            )
        )

        contexts.enter_context(
            redirect_stdout(io.StringIO())
        )


class ConfigurationEquivalenceTests(IsolatedTestCase):

    def setUp(self):
        super().setUp()
        self.approved = approved_configuration()
        self.effective = effective_configuration()

    def reject(self, candidate):
        with self.assertRaises(RuntimeError) as error:
            gate.assert_equivalent(self.approved, candidate)

        self.assertEqual(str(error.exception), DRIFT_ERROR)

    def test_authorized_configuration(self):
        gate.assert_equivalent(
            self.approved, self.effective
        )

    def test_dictionary_order_is_irrelevant(self):
        gate.assert_equivalent(
            self.approved,
            reverse_keys(self.effective)
        )

    def test_kafka_image_change(self):
        self.effective["services"]["kafka"]["image"] = (
            "synthetic-kafka:unauthorized"
        )
        self.reject(self.effective)

    def test_postgres_image_change(self):
        self.effective["services"]["postgres"]["image"] = (
            "synthetic-postgres:unauthorized"
        )
        self.reject(self.effective)

    def test_additional_environment_variable(self):
        self.effective["services"]["kafka"]["environment"][
            "UNAUTHORIZED"
        ] = "synthetic-value"

        self.reject(self.effective)

    def test_port_configuration_change(self):
        self.effective["services"]["kafka"]["ports"][0][
            "host_ip"
        ] = "0.0.0.0"

        self.reject(self.effective)

    def test_persistent_volume_change(self):
        self.effective["volumes"]["kafka_data"]["name"] = (
            "synthetic-unauthorized-volume"
        )
        self.reject(self.effective)

    def test_mount_permission_change(self):
        self.effective["services"]["kafka"]["volumes"][0][
            "read_only"
        ] = True

        self.reject(self.effective)

    def test_unauthorized_service(self):
        self.effective["services"]["unauthorized"] = {
            "image": "synthetic-service:unauthorized"
        }
        self.reject(self.effective)

    def test_restart_policy_change(self):
        self.effective["services"]["kafka"]["restart"] = (
            "always"
        )
        self.reject(self.effective)

    def test_untransformed_historical_configuration(self):
        self.reject(copy.deepcopy(self.approved))

    def test_comparison_does_not_mutate_inputs(self):
        approved_before = copy.deepcopy(self.approved)
        effective_before = copy.deepcopy(self.effective)

        gate.assert_equivalent(
            self.approved, self.effective
        )

        self.assertEqual(self.approved, approved_before)
        self.assertEqual(self.effective, effective_before)

        candidate = copy.deepcopy(self.effective)
        candidate["services"]["kafka"]["image"] = (
            "synthetic-kafka:unauthorized"
        )

        candidate_before = copy.deepcopy(candidate)
        self.reject(candidate)

        self.assertEqual(candidate, candidate_before)
        self.assertEqual(self.approved, approved_before)


class ConfigurationReconstructionTests(IsolatedTestCase):

    def setUp(self):
        super().setUp()

        self.repo = Path("/synthetic/repository")

        self.policy = {
            "gitCommit": "a" * 40,
            "composeOverride": "/synthetic/approved.json"
        }

        self.env = {"SYNTHETIC": "1"}

    def test_reconstructs_authorized_configuration(self):
        baseline_paths = []

        def fake_run(*args, **kwargs):
            if args[0] == "git":
                self.assertEqual(args, (
                    "git", "-C", str(self.repo), "show",
                    self.policy["gitCommit"] + ":compose.yaml"
                ))
                self.assertEqual(kwargs, {})
                return "services: {}"

            baseline = Path(args[args.index("-f") + 1])
            baseline_paths.append(baseline)

            self.assertEqual(
                baseline.read_text(),
                "services: {}\n"
            )

            self.assertEqual(args, (
                "docker", "compose",
                "--project-directory", str(self.repo),
                "-p", "retail-order-flow-kafka-demo",
                "--env-file", "/dev/null",
                "-f", str(baseline),
                "-f", self.policy["composeOverride"],
                "config", "--format", "json"
            ))

            self.assertEqual(kwargs, {"env": self.env})

            return json.dumps(approved_configuration())

        runner = Mock(side_effect=fake_run)

        gate.verify_configuration(
            self.policy,
            effective_configuration(),
            self.repo,
            self.env,
            runner
        )

        self.assertEqual(runner.call_count, 2)
        self.assertEqual(len(baseline_paths), 1)
        self.assertFalse(baseline_paths[0].exists())

    def test_reconstruction_rejects_configuration_drift(self):
        runner = Mock(side_effect=[
            "services: {}",
            json.dumps(approved_configuration())
        ])

        candidate = effective_configuration()

        candidate["services"]["kafka"]["image"] = (
            "synthetic-kafka:unauthorized"
        )

        with self.assertRaises(RuntimeError) as error:
            gate.verify_configuration(
                self.policy, candidate,
                self.repo, self.env, runner
            )

        self.assertEqual(str(error.exception), DRIFT_ERROR)
        self.assertEqual(runner.call_count, 2)

    def test_git_failure_blocks_compose_resolution(self):
        runner = Mock(
            side_effect=RuntimeError(
                "Synthetic baseline unavailable"
            )
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "^Synthetic baseline unavailable$"
        ):
            gate.verify_configuration(
                self.policy,
                effective_configuration(),
                self.repo,
                self.env,
                runner
            )

        runner.assert_called_once_with(
            "git", "-C", str(self.repo), "show",
            self.policy["gitCommit"] + ":compose.yaml"
        )


class DeploymentDispatchTests(IsolatedTestCase):

    def setUp(self):
        super().setUp()

        self.args = object()
        self.compose = ["docker", "compose"]
        self.env = {"SYNTHETIC": "1"}

        self.verify = Mock(
            return_value=(self.compose, self.env)
        )

        self.runner = Mock()

    def test_check_does_not_execute_runtime_command(self):
        gate.execute_gate(
            "check", self.verify,
            self.args, self.runner
        )

        self.verify.assert_called_once_with(self.args)
        self.runner.assert_not_called()

    def test_reconcile_requires_exact_governed_sequence(self):
        sequence = Mock()
        sequence.attach_mock(self.verify, "verify")
        sequence.attach_mock(self.runner, "run")

        gate.execute_gate(
            "reconcile", self.verify,
            self.args, self.runner
        )

        self.assertEqual(sequence.mock_calls, [
            call.verify(self.args),
            call.run(
                "docker", "compose",
                "up", "-d",
                "--no-recreate",
                "--no-build",
                "--pull", "never",
                env=self.env
            ),
            call.verify(self.args)
        ])

    def test_unsupported_action_blocks_all_callbacks(self):
        with self.assertRaisesRegex(
            RuntimeError,
            "^Unsupported deployment action$"
        ):
            gate.execute_gate(
                "synthetic-unsupported",
                self.verify,
                self.args,
                self.runner
            )

        self.verify.assert_not_called()
        self.runner.assert_not_called()

    def test_failed_precondition_blocks_runtime_command(self):
        for action in ("check", "reconcile"):
            with self.subTest(action=action):
                verifier = Mock(
                    side_effect=RuntimeError(
                        "Synthetic authorization failure"
                    )
                )

                runner = Mock()

                with self.assertRaisesRegex(
                    RuntimeError,
                    "^Synthetic authorization failure$"
                ):
                    gate.execute_gate(
                        action, verifier,
                        self.args, runner
                    )

                verifier.assert_called_once_with(self.args)
                runner.assert_not_called()

    def test_runtime_failure_blocks_second_verification(self):
        self.runner.side_effect = RuntimeError(
            "Synthetic runtime failure"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "^Synthetic runtime failure$"
        ):
            gate.execute_gate(
                "reconcile", self.verify,
                self.args, self.runner
            )

        self.verify.assert_called_once_with(self.args)
        self.runner.assert_called_once()

    def test_postcondition_failure_is_propagated(self):
        self.verify.side_effect = [
            (self.compose, self.env),
            RuntimeError("Synthetic postcondition failure")
        ]

        with self.assertRaisesRegex(
            RuntimeError,
            "^Synthetic postcondition failure$"
        ):
            gate.execute_gate(
                "reconcile", self.verify,
                self.args, self.runner
            )

        self.assertEqual(self.verify.call_count, 2)
        self.runner.assert_called_once()


if __name__ == "__main__":
    unittest.main()
