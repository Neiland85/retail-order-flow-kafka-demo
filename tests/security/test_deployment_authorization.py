"""Isolated deployment authorization regression tests."""

import hashlib
import importlib.util
import json
import runpy
import subprocess
import sys
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from test_deployment_gate import IsolatedTestCase

ROOT = Path(__file__).resolve().parents[2]
SECURITY = ROOT / "scripts/security"

SPEC = importlib.util.spec_from_file_location(
    "deployment_authorization_under_test",
    SECURITY / "verify-deployment.py"
)

guard = importlib.util.module_from_spec(SPEC)

with patch.object(sys, "path", [str(SECURITY), *sys.path]):
    SPEC.loader.exec_module(guard)


class AuthorizationTests(IsolatedTestCase):

    def setUp(self):
        super().setUp()

        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)

        self.root = Path(temporary.name)
        self.evidence = self.root / "evidence"
        self.closure = self.evidence / "closure"
        self.deployment = self.evidence / "deployment"

        self.closure.mkdir(parents=True)
        self.deployment.mkdir()

        self.statement = (
            self.closure / "final-closure-attestation.json"
        )

        self.public_key = self.closure / "evidence_ed25519.pub"

        self.public_key.write_text(
            "ssh-ed25519 SYNTHETIC_PUBLIC_KEY\n"
        )

        Path(str(self.statement) + ".sig").write_text(
            "SYNTHETIC_SIGNATURE\n"
        )

        self.override = self.deployment / "override.json"
        self.profile = self.root / "lab.env"

        self.values = {
            "CLARITY_KAFKA_IMAGE": "synthetic-kafka:approved",
            "CLARITY_KAFKA_VOLUME": "synthetic-active-volume",
            "CLARITY_KAFKA_CLUSTER_ID": "synthetic-cluster"
        }

        self.override.write_text(json.dumps({
            "services": {
                "kafka": {
                    "image": self.values["CLARITY_KAFKA_IMAGE"],
                    "environment": {
                        "CLUSTER_ID": "synthetic-cluster"
                    }
                }
            }
        }))

        self.clock = datetime(
            2030, 1, 1, tzinfo=UTC
        )

        self.policy = {
            "status": "LOCAL_BROKER_CHANGE_ACCEPTED",
            "productionAuthorized": False,
            "riskAcceptanceExpiresAt": (
                self.clock + timedelta(days=1)
            ).isoformat(),
            "composeOverride": (
                "/synthetic/historical/deployment/override.json"
            ),
            "composeOverrideSha256": hashlib.sha256(
                self.override.read_bytes()
            ).hexdigest(),
            "activeVolume": "synthetic-active-volume",
            "rollbackVolume": "synthetic-rollback-volume"
        }

        self.write_policy()
        self.write_profile(self.values)

        self.args = SimpleNamespace(
            repo=ROOT,
            closure=self.closure,
            profile=self.profile,
            fingerprint="SHA256:SYNTHETIC_FINGERPRINT",
            action="check"
        )

        self.fingerprint = self.args.fingerprint
        self.signature_failure = False
        self.external_attempts = []
        self.signature_checks = 0

        clock = patch.object(
            guard, "datetime", wraps=datetime
        )

        mocked_clock = clock.start()
        mocked_clock.now.return_value = self.clock
        self.addCleanup(clock.stop)

        runner = patch.object(
            guard, "run", side_effect=self.fake_run
        )

        runner.start()
        self.addCleanup(runner.stop)

    def write_policy(self):
        self.statement.write_text(json.dumps(self.policy))

    def write_profile(self, values):
        self.profile.write_text(
            "".join(
                f"{key}={value}\n"
                for key, value in values.items()
            )
        )
        self.profile.chmod(0o600)

    def fake_run(self, *args, **kwargs):
        if args[:4] == (
            "ssh-keygen", "-E", "sha256", "-lf"
        ):
            self.assertEqual(args[4], str(self.public_key))
            return f"256 {self.fingerprint} synthetic (ED25519)"

        if args[:3] == ("ssh-keygen", "-Y", "verify"):
            self.signature_checks += 1

            allowed = Path(args[args.index("-f") + 1])

            self.assertEqual(
                allowed.read_text(),
                f'{guard.IDENTITY} namespaces="{guard.NAMESPACE}" '
                "ssh-ed25519 SYNTHETIC_PUBLIC_KEY\n"
            )

            self.assertEqual(
                args[args.index("-I") + 1],
                guard.IDENTITY
            )

            self.assertEqual(
                args[args.index("-n") + 1],
                guard.NAMESPACE
            )

            self.assertEqual(
                args[args.index("-s") + 1],
                str(self.statement) + ".sig"
            )

            self.assertEqual(
                kwargs.get("data"),
                self.statement.read_text()
            )

            if self.signature_failure:
                raise RuntimeError(
                    "Command failed: ssh-keygen -Y"
                )

            return "Synthetic signature verification accepted"

        self.external_attempts.append(args)

        raise AssertionError(
            "Unexpected external command"
        )

    def reject(self, expected):
        with self.assertRaises(RuntimeError) as error:
            guard.verify(self.args)

        self.assertEqual(str(error.exception), expected)
        self.assertEqual(self.external_attempts, [])

    def test_untrusted_fingerprint(self):
        self.args.fingerprint = "SHA256:OTHER_FINGERPRINT"

        self.reject("Untrusted signing fingerprint")
        self.assertEqual(self.signature_checks, 0)

    def test_invalid_public_key_type(self):
        self.public_key.write_text(
            "ssh-rsa SYNTHETIC_PUBLIC_KEY\n"
        )

        self.reject("Invalid public key")
        self.assertEqual(self.signature_checks, 0)

    def test_signature_verification_failure(self):
        self.signature_failure = True

        self.reject("Command failed: ssh-keygen -Y")
        self.assertEqual(self.signature_checks, 1)

    def test_invalid_authorization_scope(self):
        baseline = dict(self.policy)

        for field, value in (
            ("status", "UNAUTHORIZED"),
            ("productionAuthorized", True)
        ):
            with self.subTest(field=field):
                self.policy = dict(baseline)
                self.policy[field] = value
                self.write_policy()

                self.reject("Invalid authorization scope")

    def test_expired_acceptance_and_exact_boundary(self):
        for offset in (-1, 0):
            with self.subTest(offset=offset):
                self.policy["riskAcceptanceExpiresAt"] = (
                    self.clock + timedelta(seconds=offset)
                ).isoformat()

                self.write_policy()
                self.reject("Risk acceptance expired")

    def test_relative_signed_override_path(self):
        self.policy["composeOverride"] = (
            "deployment/override.json"
        )

        self.write_policy()
        self.reject("Invalid signed override path")

    def test_override_symlink_outside_evidence_root(self):
        outside = self.root / "outside.json"
        outside.write_bytes(self.override.read_bytes())

        self.override.unlink()
        self.override.symlink_to(outside)

        self.reject("Override outside authorized evidence root")

    def test_override_integrity_mismatch(self):
        self.override.write_text("{}")
        self.reject("Authorized override integrity mismatch")

    def test_unsafe_profile_permissions(self):
        self.profile.chmod(0o644)
        self.reject("Unsafe profile permissions")

    def test_invalid_profile_entries(self):
        original = self.profile.read_text()

        for addition in (
            "INVALID_ENTRY\n",
            "UNAUTHORIZED_KEY=synthetic\n",
            "CLARITY_KAFKA_IMAGE=duplicate\n"
        ):
            with self.subTest(addition=addition):
                self.profile.write_text(original + addition)
                self.reject("Invalid profile entry")

    def test_missing_or_unauthorized_profile_values(self):
        for key in self.values:
            for missing in (True, False):
                with self.subTest(key=key, missing=missing):
                    candidate = dict(self.values)

                    if missing:
                        candidate.pop(key)
                    else:
                        candidate[key] = "unauthorized-value"

                    self.write_profile(candidate)

                    self.reject(
                        f"Unauthorized profile value: {key}"
                    )

    def test_rollback_volume_cannot_be_active(self):
        self.policy["activeVolume"] = (
            self.policy["rollbackVolume"]
        )

        self.write_policy()

        self.values["CLARITY_KAFKA_VOLUME"] = (
            self.policy["rollbackVolume"]
        )

        self.write_profile(self.values)

        self.reject("Rollback volume selected")


class ExternalProcessContractTests(IsolatedTestCase):

    def test_successful_process_returns_normalized_stdout(self):
        completed = subprocess.CompletedProcess(
            args=["synthetic", "operation"],
            returncode=0,
            stdout="  synthetic-result\n",
            stderr=""
        )

        with patch.object(
            guard.subprocess, "run",
            return_value=completed
        ) as runner:
            result = guard.run(
                "synthetic", "operation",
                env={"SYNTHETIC": "1"},
                data="synthetic-input"
            )

        self.assertEqual(result, "synthetic-result")

        runner.assert_called_once_with(
            ("synthetic", "operation"),
            env={"SYNTHETIC": "1"},
            input="synthetic-input",
            capture_output=True,
            text=True,
            timeout=90,
            check=False
        )

    def test_nonzero_process_return_code_is_rejected(self):
        completed = subprocess.CompletedProcess(
            args=["synthetic", "operation"],
            returncode=7,
            stdout="",
            stderr="synthetic failure"
        )

        with patch.object(
            guard.subprocess, "run",
            return_value=completed
        ), self.assertRaisesRegex(
            RuntimeError,
            "^Command failed: synthetic operation$"
        ):
            guard.run("synthetic", "operation")

    def test_process_timeout_is_propagated(self):
        failure = subprocess.TimeoutExpired(
            cmd=["synthetic", "operation"],
            timeout=90
        )

        with patch.object(
            guard.subprocess, "run",
            side_effect=failure
        ), self.assertRaises(subprocess.TimeoutExpired):
            guard.run("synthetic", "operation")


class CliFailureContractTests(IsolatedTestCase):

    def execute_cli(self, failure):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            closure = root / "closure"
            closure.mkdir()

            profile = root / "profile.env"
            profile.write_text("")

            argv = [
                str(SECURITY / "verify-deployment.py"),
                "--repo", str(ROOT),
                "--closure", str(closure),
                "--profile", str(profile),
                "--fingerprint", "SHA256:SYNTHETIC",
                "--action", "check"
            ]

            with (
                patch.object(sys, "argv", argv),
                patch.object(
                    sys, "path",
                    [str(SECURITY), *sys.path]
                ),
                patch(
                    "deployment_gate.execute_gate",
                    side_effect=failure
                ) as execute,
            ):
                try:
                    runpy.run_path(
                        str(SECURITY / "verify-deployment.py"),
                        run_name="__main__"
                    )
                finally:
                    execute.assert_called_once()

    def test_operational_failure_produces_blocked_exit(self):
        for failure in (
            RuntimeError("synthetic failure"),
            OSError("synthetic failure"),
            ValueError("synthetic failure"),
            subprocess.TimeoutExpired(
                cmd=["synthetic"],
                timeout=90
            ),
        ):
            with self.subTest(error=type(failure).__name__):
                with self.assertRaises(SystemExit) as error:
                    self.execute_cli(failure)

                self.assertEqual(
                    error.exception.code,
                    f"BLOCKED: {failure}"
                )

    def test_unexpected_programming_error_remains_visible(self):
        with self.assertRaisesRegex(
            TypeError,
            "^synthetic programming error$"
        ):
            self.execute_cli(
                TypeError("synthetic programming error")
            )


if __name__ == "__main__":
    unittest.main()
