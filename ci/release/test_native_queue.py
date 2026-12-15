"""Release handoff regressions using disposable Git history and mocked GitHub APIs."""

import copy
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "native_queue", Path(__file__).with_name("native_queue.py")
)
queue = importlib.util.module_from_spec(spec)
spec.loader.exec_module(queue)


class RepositoryTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.original_directory = Path.cwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, self.original_directory)
        self.env = patch.dict(
            os.environ,
            {
                "GITHUB_REPOSITORY": queue.REPOSITORY,
                "GITHUB_RUN_ID": "17",
                "GITHUB_RUN_ATTEMPT": "1",
                "GITHUB_OUTPUT": str(self.root / "outputs"),
            },
        )
        self.env.start()
        self.addCleanup(self.env.stop)
        self.git("init", "-b", "master")
        self.git("config", "user.name", "Release tests")
        self.git("config", "user.email", "release-test@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "tag.gpgsign", "false")
        self.git("remote", "add", "origin", str(self.root))
        for name in queue.METADATA:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                "1.20.0\n" if name == queue.VERSION_FILE else "Install v1.20.0\n"
            )
        (self.root / "driver.go").write_text("package driver\n")
        self.base = self.commit("baseline")

    def git(self, *args):
        return subprocess.check_output(
            ["git", *args], text=True, stderr=subprocess.PIPE
        ).strip()

    def commit(self, message):
        self.git("add", "ci", "README.md", "docs", "driver.go")
        self.git("commit", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")

    def set_event(self, name, payload, head):
        event_path = self.root / "event.json"
        event_path.write_text(json.dumps(payload))
        os.environ.update(
            GITHUB_EVENT_NAME=name, GITHUB_EVENT_PATH=str(event_path), GITHUB_SHA=head
        )

    def candidate(self):
        self.git("checkout", "-b", "release/1.21.0")
        queue.prepare("1.21.0")
        self.head = self.commit("prepared metadata")
        self.git("checkout", "master")
        self.git("commit", "--allow-empty", "-m", "concurrent protected branch change")
        self.base = self.git("rev-parse", "HEAD")
        self.git("merge", "--no-ff", "release/1.21.0", "-m", "native queue candidate")
        self.candidate_sha = self.git("rev-parse", "HEAD")
        self.git("checkout", "--detach", self.candidate_sha)
        self.git("update-ref", "refs/heads/master", self.base)
        self.group = {
            "base_ref": "refs/heads/master",
            "base_sha": self.base,
            "head_sha": self.candidate_sha,
            "head_ref": "refs/heads/gh-readonly-queue/master/pr-7-abc",
        }
        self.pr = {
            "state": "open",
            "merged": False,
            "commits": 1,
            "base": {"ref": "master", "sha": self.base},
            "head": {
                "sha": self.head,
                "ref": "release/1.21.0",
                "repo": {"full_name": queue.REPOSITORY},
            },
        }
        self.checks = {
            "total_count": 1,
            "check_runs": [
                {
                    "name": "Release PR validation",
                    "conclusion": "success",
                    "app": {"slug": "github-actions"},
                }
            ],
        }
        self.set_event(
            "merge_group",
            {"action": "checks_requested", "merge_group": self.group},
            self.candidate_sha,
        )

    def fake_api(self, path):
        return self.checks if "check-runs" in path else self.pr

    def exported(self):
        self.candidate()
        destination = self.root / "candidate"
        with patch.object(queue, "api", side_effect=self.fake_api):
            queue.inspect_queue(destination)
        retained = self.root / "validated"
        queue.retain(destination, retained)
        self.info = json.loads((retained / "candidate.json").read_text())
        self.workflow = {
            "id": 17,
            "run_attempt": 1,
            "event": "merge_group",
            "path": queue.QUEUE_WORKFLOW,
            "status": "completed",
            "conclusion": "success",
            "head_sha": self.candidate_sha,
            "head_branch": self.group["head_ref"][11:],
            "repository": {"full_name": queue.REPOSITORY},
            "head_repository": {"full_name": queue.REPOSITORY},
        }
        return retained

    def land(self):
        tree = self.git("rev-parse", self.candidate_sha + "^{tree}")
        landed = self.git(
            "commit-tree", tree, "-p", self.base, "-m", "rebased release metadata"
        )
        self.git("update-ref", "refs/heads/master", landed)
        self.pr.update(merged=True, state="closed", merge_commit_sha=landed)
        return landed


class MetadataTests(RepositoryTest):
    def test_prepare_changes_only_metadata(self):
        queue.prepare("1.21.0")
        head = self.commit("prepared")
        self.assertEqual(queue.validate_diff(self.base, head), "1.21.0")
        self.assertEqual((self.root / "driver.go").read_text(), "package driver\n")

    def test_version_order_and_canonical_identifiers(self):
        for invalid in [
            "v1.21.0",
            "2.0.0",
            "1.021.0",
            "1.21.0+build",
            "1.21.0-01",
            "1.21.0-rc..1",
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                queue.version_key(invalid)
        self.assertLess(
            queue.version_key("1.21.0-rc.9"), queue.version_key("1.21.0-rc.10")
        )
        self.assertLess(queue.version_key("1.21.0-rc.10"), queue.version_key("1.21.0"))
        for invalid in ["1.19.0", "1.20.0"]:
            with self.assertRaises(ValueError):
                queue.prepare(invalid)

    def test_driver_or_prose_edits_are_rejected(self):
        queue.prepare("1.21.0")
        for path in ["driver.go", "README.md"]:
            with self.subTest(path=path):
                original = Path(path).read_text()
                Path(path).write_text(original + "unrelated change\n")
                head = self.commit("unrelated change")
                with self.assertRaises(ValueError):
                    queue.validate_diff(self.base, head)
                Path(path).write_text(original)

    def test_whitespace_only_edits_are_not_hidden(self):
        queue.prepare("1.21.0")
        path = Path("README.md")
        path.write_text("\n" + path.read_text() + "\n")
        head = self.commit("unrelated whitespace")
        with self.assertRaisesRegex(ValueError, "prepared version metadata"):
            queue.validate_diff(self.base, head)

    def test_executable_metadata_is_rejected(self):
        queue.prepare("1.21.0")
        Path("README.md").chmod(0o755)
        head = self.commit("executable metadata")
        with self.assertRaisesRegex(ValueError, "regular non-executable"):
            queue.validate_diff(self.base, head)

    def test_prepare_refuses_symlinks_before_writing_any_file(self):
        readme = Path("README.md")
        readme.rename("readme-target")
        readme.symlink_to("readme-target")
        with self.assertRaisesRegex(ValueError, "regular files"):
            queue.prepare("1.21.0")
        self.assertEqual(Path(queue.VERSION_FILE).read_text(), "1.20.0\n")


class QueueTests(RepositoryTest):
    def test_pipeline_deployment_does_not_release(self):
        self.git("rm", queue.VERSION_FILE)
        self.git("commit", "-m", "old layout without release tracking")
        base = self.git("rev-parse", "HEAD")
        Path(queue.VERSION_FILE).parent.mkdir(parents=True, exist_ok=True)
        Path(queue.VERSION_FILE).write_text("1.20.0\n")
        head = self.commit("deploy release pipeline")
        group = {
            "base_ref": "refs/heads/master",
            "base_sha": base,
            "head_sha": head,
            "head_ref": "refs/heads/gh-readonly-queue/master/pr-9-abc",
        }
        self.set_event(
            "merge_group", {"action": "checks_requested", "merge_group": group}, head
        )
        queue.inspect_queue(self.root / "deployment")
        self.assertFalse(
            json.loads((self.root / "deployment/candidate.json").read_text())["release"]
        )

    def test_real_native_candidate_and_source_bundle(self):
        retained = self.exported()
        self.assertEqual(queue.verify_source(retained, self.workflow), self.info)
        self.assertTrue(self.info["release"])
        self.assertEqual(self.info["pr_head"], self.head)
        self.assertTrue((retained / "source.bundle").is_file())

    def test_pr_validation_uses_exact_merge_tree(self):
        self.candidate()
        self.set_event("pull_request", {"pull_request": self.pr}, self.candidate_sha)
        queue.validate_pr()
        self.assertEqual(self.git("rev-parse", "HEAD"), self.candidate_sha)

    def test_ordinary_queue_entry_cannot_publish(self):
        head = self.commit("ordinary change")
        group = {
            "base_ref": "refs/heads/master",
            "base_sha": self.base,
            "head_sha": head,
            "head_ref": "refs/heads/gh-readonly-queue/master/pr-9-abc",
        }
        self.set_event(
            "merge_group", {"action": "checks_requested", "merge_group": group}, head
        )
        with patch.object(
            queue,
            "api",
            side_effect=AssertionError("Ordinary entry queried release PR checks"),
        ):
            queue.inspect_queue(self.root / "ordinary")
        info = json.loads((self.root / "ordinary/candidate.json").read_text())
        self.assertFalse(info["release"])
        self.assertFalse((self.root / "ordinary/source.bundle").exists())

    def test_queue_entry_must_have_successful_actions_pr_validation(self):
        self.candidate()
        for change in [
            lambda: self.checks.update(total_count=101),
            lambda: self.checks["check_runs"][0].update(conclusion="failure"),
            lambda: self.checks["check_runs"][0].update(app={"slug": "another-app"}),
            lambda: self.pr["head"].update(ref="ordinary-branch"),
            lambda: self.pr.update(commits=2),
        ]:
            original_pr, original_checks = (
                copy.deepcopy(self.pr),
                copy.deepcopy(self.checks),
            )
            change()
            with (
                patch.object(queue, "api", side_effect=self.fake_api),
                self.assertRaises(ValueError),
            ):
                queue.inspect_queue(self.root / "rejected")
            self.pr, self.checks = original_pr, original_checks

    def test_changed_pr_head_cannot_validate_old_queue_tree(self):
        self.candidate()
        self.pr["head"]["sha"] = self.base
        with (
            patch.object(queue, "api", side_effect=self.fake_api),
            self.assertRaisesRegex(ValueError, "Queue tree differs"),
        ):
            queue.inspect_queue(self.root / "rejected")

    def test_other_branch_and_batched_queue_refs_are_rejected(self):
        self.candidate()
        for ref in [
            "refs/heads/topic",
            "refs/heads/gh-readonly-queue/master/pr-7-batch",
            "refs/heads/gh-readonly-queue/main/pr-7-abc",
        ]:
            self.group["head_ref"] = ref
            self.set_event(
                "merge_group",
                {"action": "checks_requested", "merge_group": self.group},
                self.candidate_sha,
            )
            with self.assertRaises(ValueError):
                queue.inspect_queue(self.root / "rejected")

    def test_publication_requires_successful_upstream_queue_producer(self):
        self.exported()
        self.set_event(
            "workflow_run",
            {"workflow_run": {"id": 17, "head_sha": self.candidate_sha}},
            self.base,
        )
        for field, value in [
            ("event", "pull_request"),
            ("path", ".github/workflows/other.yml"),
            ("conclusion", "failure"),
            ("status", "in_progress"),
            ("head_sha", "a" * 40),
            ("head_repository", {"full_name": "someone/gocql"}),
        ]:
            workflow = dict(self.workflow, **{field: value})
            with (
                self.subTest(field=field),
                patch.object(queue, "api", return_value=workflow),
                self.assertRaises(ValueError),
            ):
                queue.producer()
        with patch.object(queue, "api", return_value=self.workflow):
            self.assertEqual(queue.producer(), self.workflow)

    def test_missing_ambiguous_expired_and_truncated_artifacts_fail(self):
        self.exported()
        self.set_event(
            "workflow_run",
            {"workflow_run": {"id": 17, "head_sha": self.candidate_sha}},
            self.base,
        )
        valid = {"name": "release-validated", "expired": False}
        for inventory in [
            {"total_count": 0, "artifacts": []},
            {"total_count": 2, "artifacts": [valid, valid]},
            {"total_count": 1, "artifacts": [dict(valid, expired=True)]},
            {"total_count": 101, "artifacts": [valid]},
        ]:
            with (
                patch.object(queue, "api", side_effect=[self.workflow, inventory]),
                self.assertRaises(ValueError),
            ):
                queue.download(self.root / "download")

    def test_producer_attempt_tree_and_pr_identity_cannot_change(self):
        retained = self.exported()
        for field, value in [
            ("producer_attempt", 2),
            ("candidate", "a" * 40),
            ("tree", "b" * 40),
            ("pr", 8),
            ("validated", False),
            ("repository", "someone/gocql"),
        ]:
            changed = dict(self.info, **{field: value})
            (retained / "candidate.json").write_text(json.dumps(changed))
            with self.subTest(field=field), self.assertRaises(ValueError):
                queue.verify_source(retained, self.workflow)

    def test_rebase_landing_and_later_master_commits_are_supported(self):
        self.exported()
        landed = self.land()
        self.assertNotEqual(landed, self.candidate_sha)
        with patch.object(queue, "api", side_effect=self.fake_api):
            self.assertEqual(queue.landed_commit(self.info), landed)
        later = self.git(
            "commit-tree", self.info["tree"], "-p", landed, "-m", "later master commit"
        )
        self.git("update-ref", "refs/heads/master", later)
        with patch.object(queue, "api", side_effect=self.fake_api):
            self.assertEqual(queue.landed_commit(self.info), landed)

    def test_removed_and_wrong_tree_queue_entries_do_not_publish(self):
        self.exported()
        with patch.object(queue, "api", side_effect=self.fake_api):
            self.assertIsNone(queue.landed_commit(self.info))
            self.pr["state"] = "closed"
            with self.assertRaisesRegex(ValueError, "closed without merging"):
                queue.landed_commit(self.info)
            self.pr.update(merged=True, merge_commit_sha=self.base)
            # A merge commit before the recorded queue base is never eligible.
            self.assertIsNone(queue.landed_commit(self.info))
            wrong = self.git(
                "commit-tree",
                self.git("rev-parse", self.base + "^{tree}"),
                "-p",
                self.base,
                "-m",
                "wrong landing",
            )
            self.git("update-ref", "refs/heads/master", wrong)
            self.pr["merge_commit_sha"] = wrong
            with self.assertRaisesRegex(ValueError, "Landed release tree differs"):
                queue.landed_commit(self.info)

    def test_publication_input_rechecks_landing_on_retries(self):
        retained = self.exported()
        landed = self.land()
        self.info["landed"] = landed
        (retained / "candidate.json").write_text(json.dumps(self.info))
        self.set_event(
            "workflow_run",
            {"workflow_run": {"id": 17, "head_sha": self.candidate_sha}},
            self.base,
        )

        def api(path):
            return self.workflow if "/actions/runs/" in path else self.pr

        with patch.object(queue, "api", side_effect=api):
            queue.publish_input(retained)
            queue.publish_input(retained)
            self.pr["head"]["sha"] = self.base
            with self.assertRaisesRegex(ValueError, "identity changed"):
                queue.publish_input(retained)

    def test_landing_timeout_and_ordinary_handoff_do_not_publish(self):
        self.exported()
        with patch.object(queue, "download", return_value={"release": False}):
            queue.handoff(self.root / "ordinary-handoff")
        with (
            patch.object(queue, "download", return_value=self.info),
            patch.object(queue.time, "monotonic", side_effect=[0, 1501]),
            self.assertRaisesRegex(ValueError, "has not landed"),
        ):
            queue.handoff(self.root / "timed-out-handoff")

    def test_candidate_from_different_attempt_cannot_be_retained(self):
        retained = self.exported()
        os.environ["GITHUB_RUN_ATTEMPT"] = "2"
        with self.assertRaisesRegex(ValueError, "another queue run"):
            queue.retain(retained, self.root / "wrong-attempt")


if __name__ == "__main__":
    unittest.main()
