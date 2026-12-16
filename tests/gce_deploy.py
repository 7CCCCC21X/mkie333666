"""Local-only contract tests for google-cloud.sh, with a recording gcloud executable."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SOURCE = Path(__file__).resolve().parents[1] / "deploy/google-cloud"
FAKE_GCLOUD = """#!/bin/bash
set -eu
echo "$*" >> calls
[[ $1 = --project=sample-project-123 && $2 = --quiet ]] || exit 51
shift 2
case "$*" in
  "projects describe "*) echo sample-project-123 ;;
  "billing projects describe "*) echo "${BILLING:-True}" ;;
  "services list "*|"services enable "*) exit 0 ;;
  "compute instances list "*) echo "${MACHINE:-}" ;;
  "compute instances describe "*) echo "${STATE:-RUNNING}" ;;
  "compute networks list "*) echo "${NETWORK:-}" ;;
  "compute networks subnets list "*|"compute firewall-rules list "*) exit 0 ;;
  "compute networks create "*|"compute networks subnets create "*|"compute firewall-rules create "*|"compute instances create "*) exit 0 ;;
  "compute ssh "*)
    if [[ "$*" = *mktemp* ]]; then echo "${STAGE:-/tmp/predict-paper.123456abcdef}"; fi
    if [[ "$*" = *install.sh* && ${FAIL_INSTALL:-} = yes ]]; then exit 17; fi ;;
  "compute scp "*) exit 0 ;;
  *) echo "unexpected gcloud action" >&2; exit 52 ;;
esac
"""


class GceDeploy(unittest.TestCase):
    def setUp(self):
        area = tempfile.TemporaryDirectory()
        self.addCleanup(area.cleanup)
        self.work = Path(area.name)
        shutil.copyfile(SOURCE / "google-cloud.sh", self.work / "google-cloud.sh")
        (self.work / "gcloud").write_text(FAKE_GCLOUD)
        (self.work / "gcloud").chmod(0o700)
        payload = b"not an actual release"
        (self.work / "release.tar.gz").write_bytes(payload)
        (self.work / "release.tar.gz.sha256").write_text(
            f"{hashlib.sha256(payload).hexdigest()}  release.tar.gz\n"
        )

    def invoke(self, action, *args, ok=True, **env):
        (self.work / "calls").write_text("")
        result = subprocess.run(
            ["bash", "google-cloud.sh", action, *args],
            cwd=self.work,
            env={"GCP_PROJECT_ID": "sample-project-123",
                 "PATH": f"{self.work}:/usr/bin:/bin", **env},
            capture_output=True, text=True, timeout=5, check=False,
        )
        self.assertEqual(result.returncode == 0, ok, result.stdout + result.stderr)
        return (self.work / "calls").read_text()

    def test_plan_does_not_contact_gcp_and_invalid_arguments_fail_closed(self):
        self.assertFalse(self.invoke("plan"))
        for key, value in (("--name", "a;exit"), ("--zone", "../"),
                           ("--project", ""), ("--machine", "x")):
            self.assertFalse(self.invoke("create", key, value, ok=False))
        self.assertFalse(self.invoke("unsupported", ok=False))

    def test_new_instance_uses_iap_without_service_account_or_public_ingress(self):
        calls = self.invoke("create", "--machine", "e2-micro", "--zone", "us-central1-a")
        for flag in ["--source-ranges=35.235.240.0/20", "--rules=tcp:22", "--no-scopes",
                     "--no-service-account", "--deletion-protection", "--no-boot-disk-auto-delete",
                     "--subnet-mode=custom", "--machine-type=e2-micro", "--region=us-central1",
                     "enable-oslogin=TRUE", "sha256sum -c", "predictctl health"]:
            self.assertIn(flag, calls)
        for line in calls.splitlines():
            if "compute ssh" in line or "compute scp" in line:
                self.assertIn("--tunnel-through-iap", line)
                self.assertIn("--ssh-key-expire-after=", line)
        for text in ["0.0.0.0/0", "TELEGRAM_BOT_TOKEN", ".env", " delete "]:
            self.assertNotIn(text, calls)

    def test_install_existing_and_controls_do_not_create_cloud_resources(self):
        calls = self.invoke("deploy", "--name", "server-a")
        self.assertIn("compute scp", calls)
        self.assertIn("server-a:/tmp/predict-paper.", calls)
        self.assertNotIn("create ", calls)
        self.assertNotIn("services enable", calls)
        for cmd in ("health", "status", "stop", "start", "emergency", "compare", "tg-test", "rollback",
                    "web-token", "latency"):
            calls = self.invoke(cmd)
            self.assertIn(f"predictctl {cmd}", calls)
            self.assertEqual(len(calls.splitlines()), 1)

    def test_web_console_is_forwarded_to_local_loopback_only(self):
        calls = self.invoke("web")
        self.assertEqual(len(calls.splitlines()), 1)
        for text in ["compute ssh", "--tunnel-through-iap", "--ssh-key-expire-after=",
                     "-L127.0.0.1:8787:127.0.0.1:8787", "ExitOnForwardFailure=yes",
                     "predictctl web"]:
            self.assertIn(text, calls)
        for text in ["0.0.0.0", "web-token", "create "]:
            self.assertNotIn(text, calls)

    def test_permissions_collision_and_corrupt_package_block_install(self):
        self.assertNotIn("services enable", self.invoke("create", BILLING="False", ok=False))
        for env in ({"MACHINE": "predict-paper"}, {"NETWORK": "another-owner"}):
            calls = self.invoke("create", ok=False, **env)
            self.assertNotIn("instances create", calls)
            self.assertNotIn("compute ssh", calls)
        self.assertNotIn("compute ssh", self.invoke("deploy", STATE="STOPPED", ok=False))
        self.assertNotIn("compute scp", self.invoke("deploy", STAGE="/unexpected", ok=False))
        self.assertNotIn("predictctl health", self.invoke("deploy", FAIL_INSTALL="yes", ok=False))
        (self.work / "release.tar.gz").write_text("mismatch")
        self.assertFalse(self.invoke("create", ok=False))


if __name__ == "__main__":
    unittest.main()
