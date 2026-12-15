#!/usr/bin/env python3
"""Bind metadata-only release PRs, native queue validation and landed publication.

PR checks use protected base helpers; publication uses default-branch helpers.
Queue validation has read-only credentials. Publication never runs candidate code.
"""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time


REPOSITORY = "scylladb/gocql"
VERSION_FILE = "ci/release/version"
METADATA = (VERSION_FILE, "README.md", "docs/source/quick-start.md")
QUEUE_WORKFLOW = ".github/workflows/release-queue.yml"
SHA = re.compile(r"[0-9a-f]{40}")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def run(*args):
    return subprocess.check_output(
        args, text=True, stderr=subprocess.PIPE, timeout=120
    ).strip()


def git(*args):
    return run("git", *args)


def api(path):
    return json.loads(run("gh", "api", path))


def repository():
    require(
        os.environ.get("GITHUB_REPOSITORY") == REPOSITORY,
        "Release requires the upstream repository.",
    )
    return REPOSITORY


def event(name):
    repository()
    require(os.environ.get("GITHUB_EVENT_NAME") == name, f"Expected {name} event.")
    return json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())


def sha(value):
    require(
        isinstance(value, str) and SHA.fullmatch(value),
        "Expected a full lowercase commit/tree SHA.",
    )
    return value


def version_key(value):
    require(isinstance(value, str), "Expected a version string.")
    match = re.fullmatch(
        r"1\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9A-Za-z.-]+))?", value
    )
    require(match, "Expected bare canonical v1 SemVer.")
    pre = match[3]
    identifiers = pre.split(".") if pre is not None else []
    for part in identifiers:
        require(
            part and (not part.isdigit() or part == "0" or not part.startswith("0")),
            "Invalid prerelease identifier.",
        )
    return (
        int(match[1]),
        int(match[2]),
        (1,)
        if pre is None
        else (
            0,
            tuple(
                (0, int(part)) if part.isdigit() else (1, part) for part in identifiers
            ),
        ),
    )


def source_version(ref):
    value = git("show", f"{sha(ref)}:{VERSION_FILE}").strip()
    version_key(value)
    return value


def blob(ref, name):
    return subprocess.check_output(["git", "show", f"{sha(ref)}:{name}"], text=True)


def prepared_files(original, version):
    old = original[VERSION_FILE].strip()
    require(version_key(version) > version_key(old), "Release version must increase.")
    result = {VERSION_FILE: version + "\n"}
    for name in METADATA[1:]:
        require(
            "v" + old in original[name], f"{name} must document the previous version."
        )
        result[name] = original[name].replace("v" + old, "v" + version)
    return result


def prepare(version):
    require(
        all(Path(name).is_file() and not Path(name).is_symlink() for name in METADATA),
        "Metadata must be regular files.",
    )
    files = {name: Path(name).read_text() for name in METADATA}
    prepared = prepared_files(files, version)
    for name, text in prepared.items():
        Path(name).write_text(text)


def validate_diff(base, head):
    sha(base)
    sha(head)
    changed = set(git("diff", "--name-only", base, head).splitlines())
    require(
        changed == set(METADATA),
        "Release PRs may change only the three prepared metadata files.",
    )
    original = {name: blob(base, name) for name in METADATA}
    version = source_version(head)
    expected = prepared_files(original, version)
    for name in METADATA:
        require(
            git("ls-tree", head, "--", name).startswith("100644 blob "),
            "Metadata must remain regular non-executable files.",
        )
        require(
            blob(head, name) == expected[name],
            f"{name} differs from prepared version metadata.",
        )
    return version


def output(**values):
    target = os.environ.get("GITHUB_OUTPUT")
    if target:
        with open(target, "a") as stream:
            for key, value in values.items():
                value = str(value).lower() if isinstance(value, bool) else str(value)
                require(
                    "\n" not in key + value and "\r" not in key + value,
                    "Multiline workflow output.",
                )
                stream.write(f"{key}={value}\n")


def fetch(commit):
    git("fetch", "--no-tags", "origin", sha(commit))
    require(git("rev-parse", "FETCH_HEAD") == commit, "Fetched source changed.")


def validate_pr():
    payload = event("pull_request")
    pr = payload["pull_request"]
    require(pr["commits"] == 1, "Release metadata must be a single commit.")
    require(
        pr["base"]["ref"] == "master"
        and pr["head"]["repo"]["full_name"] == repository(),
        "Release PR must come from this repository and target master.",
    )
    base, head = sha(pr["base"]["sha"]), sha(pr["head"]["sha"])
    fetch(head)
    version = validate_diff(base, head)
    require(pr["head"]["ref"] == "release/" + version, "Use a release/VERSION branch.")
    candidate = sha(os.environ["GITHUB_SHA"])
    fetch(candidate)
    require(
        git("merge-tree", "--write-tree", base, head)
        == git("rev-parse", candidate + "^{tree}"),
        "PR merge candidate differs from its prepared head.",
    )
    git("checkout", "--detach", candidate)
    output(version=version, target=candidate)


def queue_pr(group, version):
    match = re.fullmatch(
        r"refs/heads/gh-readonly-queue/master/pr-([1-9][0-9]*)(?:-[0-9a-f]+)?",
        group["head_ref"],
    )
    require(match, "Release requires a single native merge-queue entry.")
    number = int(match[1])
    pr = api(f"repos/{repository()}/pulls/{number}")
    require(pr["commits"] == 1, "Release metadata must be a single commit.")
    require(
        pr["state"] == "open"
        and pr["base"]["ref"] == "master"
        and pr["head"]["repo"]["full_name"] == repository(),
        "Queued release PR identity changed.",
    )
    require(
        pr["head"]["ref"] == "release/" + version,
        "Queued release must use release/VERSION.",
    )
    head = sha(pr["head"]["sha"])
    fetch(head)
    require(
        git("merge-tree", "--write-tree", group["base_sha"], head)
        == git("rev-parse", group["head_sha"] + "^{tree}"),
        "Queue tree differs from the single release PR.",
    )
    checks = api(
        f"repos/{repository()}/commits/{head}/check-runs?per_page=100&filter=latest"
    )
    require(checks["total_count"] <= 100, "PR check inventory is truncated.")
    require(
        any(
            check["name"] == "Release PR validation"
            and check["conclusion"] == "success"
            and check["app"]["slug"] == "github-actions"
            for check in checks["check_runs"]
        ),
        "Release PR validation must pass on the exact PR head.",
    )
    return number, head


def inspect_queue(destination):
    payload = event("merge_group")
    require(payload["action"] == "checks_requested", "Unexpected queue action.")
    group = payload["merge_group"]
    base, head = sha(group["base_sha"]), sha(group["head_sha"])
    require(
        group["base_ref"] == "refs/heads/master"
        and head == sha(os.environ["GITHUB_SHA"]),
        "Unexpected queue source or target.",
    )
    fetch(head)
    git("merge-base", "--is-ancestor", base, head)
    # The workflow deployment introduces the tracking file without releasing.
    release = bool(git("ls-tree", base, "--", VERSION_FILE)) and source_version(
        base
    ) != source_version(head)
    info = {
        "schema": 1,
        "repository": repository(),
        "release": release,
        "producer_run": int(os.environ["GITHUB_RUN_ID"]),
        "producer_attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]),
        "base": base,
        "candidate": head,
        "head_ref": group["head_ref"],
        "tree": sha(git("rev-parse", head + "^{tree}")),
    }
    if release:
        version = validate_diff(base, head)
        number, pr_head = queue_pr(group, version)
        info.update(version=version, pr=number, pr_head=pr_head)
    destination.mkdir(parents=True, exist_ok=False)
    (destination / "candidate.json").write_text(json.dumps(info, sort_keys=True) + "\n")
    if release:
        git("update-ref", "refs/release/candidate", head)
        git(
            "bundle",
            "create",
            str(destination.resolve() / "source.bundle"),
            "refs/release/candidate",
        )
    git("checkout", "--detach", head)
    output(release=release, version=info.get("version", ""), target=head)


def retain(source, destination):
    info = json.loads((source / "candidate.json").read_text())
    require(
        info["candidate"] == os.environ["GITHUB_SHA"]
        and info["producer_run"] == int(os.environ["GITHUB_RUN_ID"])
        and info["producer_attempt"] == int(os.environ["GITHUB_RUN_ATTEMPT"]),
        "Candidate belongs to another queue run.",
    )
    info["validated"] = True
    destination.mkdir(parents=True, exist_ok=False)
    (destination / "candidate.json").write_text(json.dumps(info, sort_keys=True) + "\n")
    if info["release"]:
        shutil.copyfile(source / "source.bundle", destination / "source.bundle")


def producer():
    webhook = event("workflow_run")["workflow_run"]
    run_id = webhook["id"]
    require(type(run_id) is int and run_id > 0, "Invalid producer run.")
    workflow = api(f"repos/{repository()}/actions/runs/{run_id}")
    require(
        workflow["event"] == "merge_group"
        and workflow["path"] == QUEUE_WORKFLOW
        and workflow["status"] == "completed"
        and workflow["conclusion"] == "success"
        and workflow["head_sha"] == webhook["head_sha"]
        and workflow["repository"]["full_name"] == repository()
        and workflow["head_repository"]["full_name"] == repository(),
        "Producer is not a successful upstream native queue run.",
    )
    return workflow


def verify_source(source, workflow):
    info = json.loads((source / "candidate.json").read_text())
    require(
        info["schema"] == 1
        and info["repository"] == repository()
        and info["validated"] is True
        and type(info["release"]) is bool
        and info["producer_run"] == workflow["id"]
        and info["producer_attempt"] == workflow["run_attempt"]
        and info["candidate"] == workflow["head_sha"]
        and info["head_ref"] == "refs/heads/" + workflow["head_branch"],
        "Artifact differs from its queue producer.",
    )
    if not info["release"]:
        return info
    sha(info["base"])
    sha(info["candidate"])
    sha(info["tree"])
    sha(info["pr_head"])
    require(type(info["pr"]) is int and info["pr"] > 0, "Invalid release PR.")
    require(
        re.fullmatch(
            r"refs/heads/gh-readonly-queue/master/pr-"
            + str(info["pr"])
            + r"(?:-[0-9a-f]+)?",
            info["head_ref"],
        ),
        "Artifact names a different queue PR.",
    )
    git("bundle", "verify", str(source.resolve() / "source.bundle"))
    git(
        "fetch",
        str(source.resolve() / "source.bundle"),
        "+refs/release/candidate:refs/release/verified",
    )
    require(
        git("rev-parse", "refs/release/verified") == info["candidate"]
        and git("rev-parse", info["candidate"] + "^{tree}") == info["tree"],
        "Retained bundle differs from the tested queue tree.",
    )
    git("merge-base", "--is-ancestor", info["base"], info["candidate"])
    require(
        validate_diff(info["base"], info["candidate"]) == info["version"],
        "Retained version metadata changed.",
    )
    require(
        git("merge-tree", "--write-tree", info["base"], info["pr_head"])
        == info["tree"],
        "Retained tree differs from the release PR.",
    )
    return info


def download(destination):
    workflow = producer()
    artifacts = api(
        f"repos/{repository()}/actions/runs/{workflow['id']}/artifacts?per_page=100"
    )
    require(
        artifacts["total_count"] <= 100, "Producer artifact inventory is truncated."
    )
    matches = [
        item for item in artifacts["artifacts"] if item["name"] == "release-validated"
    ]
    require(
        len(matches) == 1 and not matches[0]["expired"],
        "Validated queue artifact is missing, ambiguous or expired.",
    )
    run(
        "gh",
        "run",
        "download",
        str(workflow["id"]),
        "--repo",
        repository(),
        "--name",
        "release-validated",
        "--dir",
        str(destination),
    )
    return verify_source(destination, workflow)


def landed_commit(info):
    pr = api(f"repos/{repository()}/pulls/{info['pr']}")
    require(
        pr["base"]["ref"] == "master"
        and pr["head"]["sha"] == info["pr_head"]
        and pr["head"]["repo"]["full_name"] == repository()
        and pr["head"]["ref"] == "release/" + info["version"],
        "Release PR identity changed before landing.",
    )
    if not pr["merged"]:
        require(pr["state"] == "open", "Release PR was closed without merging.")
        return None
    landed = sha(pr["merge_commit_sha"])
    git("fetch", "--no-tags", "origin", "+refs/heads/master:refs/remotes/origin/master")
    history = git(
        "rev-list", "--first-parent", f"{info['base']}..refs/remotes/origin/master"
    ).splitlines()
    git("merge-base", "--is-ancestor", info["base"], "refs/remotes/origin/master")
    if landed not in history:
        return None
    require(
        git("rev-parse", landed + "^{tree}") == info["tree"],
        "Landed release tree differs from the validated queue tree.",
    )
    parents = git("show", "-s", "--format=%P", landed).split()
    require(len(parents) == 1, "Release must land as a single rebased metadata commit.")
    require(
        validate_diff(parents[0], landed) == info["version"],
        "Landed commit changes more than prepared metadata.",
    )
    return landed


def handoff(destination):
    info = download(destination)
    if not info["release"]:
        output(release=False)
        return
    deadline = time.monotonic() + 25 * 60
    while time.monotonic() < deadline:
        landed = landed_commit(info)
        if landed:
            info["landed"] = landed
            (destination / "candidate.json").write_text(
                json.dumps(info, sort_keys=True) + "\n"
            )
            output(release=True, target=landed, version=info["version"])
            return
        time.sleep(15)
    raise ValueError(
        "Validated queue tree has not landed; retry this original publication run after landing."
    )


def publish_input(source):
    info = verify_source(source, producer())
    require(
        info["release"] and landed_commit(info) == info["landed"],
        "Publication requires the exact landed queue tree.",
    )
    output(version=info["version"], target=info["landed"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=["prepare", "pr", "queue", "retain", "handoff", "publish-input"],
    )
    parser.add_argument("--version")
    parser.add_argument("--input", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.command == "prepare":
        prepare(args.version)
    elif args.command == "pr":
        validate_pr()
    elif args.command == "queue":
        inspect_queue(args.output)
    elif args.command == "retain":
        retain(args.input, args.output)
    elif args.command == "handoff":
        handoff(args.output)
    elif args.command == "publish-input":
        publish_input(args.input)


if __name__ == "__main__":
    main()
