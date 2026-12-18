# Copyright (C) 2026 ScyllaDB
# Use of this source code is governed by a license that can be found in the LICENSE file.

"""Publication must reuse exact successful PR validation, including recovery."""

import copy
import os
import unittest
from unittest.mock import patch

import merged_pr
from test_native_queue import RepositoryTest


class MergedPRTests(RepositoryTest):
    def setUp(self):
        super().setUp()
        self.candidate()
        self.landed = self.land()
        self.workflow = {
            "id": 17,
            "run_attempt": 1,
            "path": merged_pr.WORKFLOW,
            "event": "pull_request",
            "status": "completed",
            "conclusion": "success",
            "head_sha": self.head,
            "head_branch": "release/1.21.0",
            "repository": {"full_name": merged_pr.repository()},
            "head_repository": {"full_name": merged_pr.repository()},
        }
        self.runs = {"total_count": 1, "workflow_runs": [self.workflow]}
        self.jobs = {
            "total_count": 1,
            "jobs": [
                {
                    "name": "Release PR validation",
                    "head_sha": self.head,
                    "conclusion": "success",
                }
            ],
        }
        self.api_patch = patch.object(merged_pr, "api", side_effect=self.fake_api)
        self.api_patch.start()
        self.addCleanup(self.api_patch.stop)

    def fake_api(self, path):
        if "/pulls/" in path:
            return self.pr
        if "/jobs?" in path:
            return self.jobs
        if "/runs?" in path:
            return self.runs
        return self.workflow

    def test_merged_pr_reuses_validation_without_a_queue_run_or_artifact(self):
        info = merged_pr.inspect(7)
        self.assertEqual(info["landed"], self.landed)
        self.assertEqual(info["pr_head"], self.head)
        self.assertEqual(info["producer_run"], 17)
        self.assertEqual(info["version"], "1.21.0")
        self.assertNotEqual(self.landed, self.head)
        later = self.git(
            "commit-tree",
            self.git("rev-parse", self.base + "^{tree}"),
            "-p",
            self.landed,
            "-m",
            "later changes",
        )
        self.git("update-ref", "refs/heads/master", later)
        self.assertEqual(merged_pr.inspect(7), info)

    def test_failed_wrong_or_unfinished_validation_is_rejected(self):
        for field, value in [
            ("status", "in_progress"),
            ("conclusion", "failure"),
            ("event", "push"),
            ("path", ".github/workflows/pr.yml"),
            ("head_sha", self.base),
            ("head_branch", "other"),
            ("head_repository", {"full_name": "someone/gocql"}),
        ]:
            original = copy.deepcopy(self.workflow)
            self.workflow[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                merged_pr.inspect(7, 17)
            self.workflow = original

    def test_missing_failed_or_truncated_gate_is_rejected(self):
        for jobs in [
            {"total_count": 0, "jobs": []},
            {"total_count": 101, "jobs": []},
            {
                "total_count": 1,
                "jobs": [
                    {
                        "name": "Release PR validation",
                        "conclusion": "skipped",
                        "head_sha": self.head,
                    }
                ],
            },
            {
                "total_count": 1,
                "jobs": [
                    {
                        "name": "Release PR validation",
                        "conclusion": "success",
                        "head_sha": self.base,
                    }
                ],
            },
        ]:
            self.jobs = jobs
            with self.subTest(jobs=jobs), self.assertRaises(ValueError):
                merged_pr.inspect(7)

    def test_missing_or_truncated_validation_inventory_is_rejected(self):
        for runs in [
            {"total_count": 0, "workflow_runs": []},
            {"total_count": 101, "workflow_runs": [self.workflow]},
        ]:
            self.runs = runs
            with self.assertRaises(ValueError):
                merged_pr.inspect(7)

    def test_changed_landed_tree_or_pr_identity_is_rejected(self):
        for change in [
            lambda: self.pr.update(merged=False),
            lambda: self.pr.update(commits=2),
            lambda: self.pr["head"].update(ref="other"),
            lambda: self.pr["head"].update(repo={"full_name": "someone/gocql"}),
            lambda: self.pr["base"].update(ref="other"),
        ]:
            original = copy.deepcopy(self.pr)
            change()
            with self.assertRaises(ValueError):
                merged_pr.inspect(7)
            self.pr = original
        tree = self.git("rev-parse", self.base + "^{tree}")
        wrong = self.git("commit-tree", tree, "-p", self.landed, "-m", "wrong landing")
        self.git("update-ref", "refs/heads/master", wrong)
        self.pr["merge_commit_sha"] = wrong
        with self.assertRaises(ValueError):
            merged_pr.inspect(7)

    def test_retry_is_bound_to_the_original_validation_attempt(self):
        os.environ.update(
            GITHUB_EVENT_NAME="workflow_dispatch",
            GITHUB_REF="refs/heads/master",
            RELEASE_PR="7",
        )
        destination = self.root / "publication"
        with patch(
            "sys.argv", ["merged_pr.py", "handoff", "--output", str(destination)]
        ):
            merged_pr.main()
        with patch(
            "sys.argv", ["merged_pr.py", "publish-input", "--input", str(destination)]
        ):
            merged_pr.main()
            self.workflow["run_attempt"] = 2
            with self.assertRaisesRegex(ValueError, "attempt or source changed"):
                merged_pr.main()

    def test_closed_event_and_recovery_require_master_and_merged_pr(self):
        os.environ["GITHUB_REF"] = "refs/heads/master"
        self.set_event(
            "pull_request_target",
            {"action": "closed", "number": 7, "pull_request": self.pr},
            self.landed,
        )
        self.assertEqual(merged_pr.requested_pr(), 7)
        os.environ["GITHUB_REF"] = "refs/heads/topic"
        with self.assertRaises(ValueError):
            merged_pr.requested_pr()
        os.environ.update(
            GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_REF="refs/heads/master"
        )
        for value in ["", "0", "7\n", "7;exit", "-7"]:
            os.environ["RELEASE_PR"] = value
            with self.assertRaises(ValueError):
                merged_pr.requested_pr()


if __name__ == "__main__":
    unittest.main()
