# Releasing gocql

Releases use a metadata-only pull request and the existing full **Release PR
validation**. After approval and merge, publication verifies the successful
validation and landed source, creates a commit signed with the trusted publisher key, and
publishes the paired root and LZ4 module tags at that commit. A merge queue is
optional and is not a publication prerequisite.

Do not create release tags or GitHub Releases by hand. Go proxies and checksum
databases cache published versions: never move, replace or delete a published
tag. Correct mistakes with a new version and, if needed, a later `retract`.

## Publisher setup

Merge the workflow/tooling PR before using the pipeline. Preserve existing
pull-request reviews, approval-after-last-push, resolved review threads, linear
history, deletion protection and administrator policies. Optional native queue
configuration can be audited read-only with:

```sh
GITHUB_REPOSITORY=scylladb/gocql python3 ci/release/check_settings.py
```

The `release` environment must allow only `master`, where the trusted publication
workflow runs. PR and queue refs must not receive release credentials. Keep no
required reviewer or wait timer on that environment. Its secrets are:

- `GPG_PRIVATE_KEY`: armored private key matching `ci/release/release-signing-key.asc`.
- `GPG_PASSPHRASE`: passphrase, or empty for the unprotected publisher key.

Trusted fingerprint: `71A6 D227 11CD B7C2 446D 21CF BF4B F97A 8D4D F1AA`.
Rotate the committed public certificate/fingerprint through review before changing
the environment secret. The committed key identifies `ScyllaDB Publisher <publish.code@scylladb.com>`.
GitHub must recognize that key and signing email to verify the release commit
as well as the tags. The publisher uses its built-in
`GITHUB_TOKEN` for tags and Releases. Tag rules must allow it to create both
release tag patterns. No branch-write bypass is needed: the signed commit is
published through its tags, without rewriting or advancing `master`.

## Prepare a release PR

1. Complete readiness checklist [#1068](https://github.com/scylladb/gocql/issues/1068).
   Resolve all open `release-blocker` issues. Automation checks blockers but does
   not replace the content checklist.
2. Merge all driver, CI, documentation and release-tooling changes through
   ordinary reviewed PRs first. A release PR contains version metadata only.
3. Start `release/VERSION` from current `master` and prepare both modules:

   ```sh
   git switch -c release/1.22.0 origin/master
   python3 ci/release/native_queue.py prepare --version 1.22.0
   git add ci/release/version README.md docs/source/quick-start.md
   git commit -m 'Prepare v1.22.0 release'
   ```

4. Open the PR against `master`. Keep exactly one metadata commit. The only
   permitted changes are those generated in the three files above; code,
   workflows, symlinks, executable metadata and unrelated prose are rejected.
5. Wait for **Release PR validation** and normal PR checks, obtain the required
   independent approval, then rebase-merge the PR (through the queue if enabled).
   If master changes the resulting source tree, update the release branch and
   rerun validation before merging. Publication requires the landed tree to
   match the successfully validated release head exactly.

Versions are bare canonical v1 SemVer (`1.22.0`, `1.22.0-rc.1`), without a leading
`v`, build metadata or leading zeroes. Versions must increase. Both modules retain
v1 paths; a v2 release needs a separately reviewed module-path migration.

The root continues to require its existing published LZ4 version during release
preparation. Do not pin a version whose LZ4 tag does not exist yet.

## Validation and publication

**Release PR** validates the exact prepared head and PR merge tree. It runs root
and LZ4 unit tests on amd64 and arm64, linting, the full ScyllaDB and Cassandra
matrix on both architectures, the external GoCQL driver compatibility matrix,
release helper tests and the candidate documentation build. Validation jobs
never enter the `release` environment or receive signing keys.

**Release publication** starts when an upstream `release/VERSION` PR merges.
Trusted default-branch code checks the merged PR identity, single metadata commit,
first-parent landing, exact tree, successful upstream `Release PR` workflow and
successful **Release PR validation** job on that head. It retains the run,
attempt, PR head, landed SHA and tree, then verifies the same identity again in
the publisher job. It reuses existing validation rather than rerunning the
release matrix. Later changes on master do not enter the release source.

The trusted Go controller rechecks module metadata, blockers and remote state.
It replaces the landed metadata commit in the release history with a signed
commit that has the same parent and tree. Both author and committer use the
publisher key's identity, and the commit is signed by that key. The original
metadata commit is not an ancestor of the signed replacement. Master keeps its
original history; both release tags reference the signed replacement.
LZ4 is published and verified before root:

| Module | Module path | Signed annotated tag | Release title |
| --- | --- | --- | --- |
| Root | `github.com/gocql/gocql` | `v<version>` | `v<version>` |
| LZ4 | `github.com/scylladb/gocql/lz4` | `lz4/v<version>` | `lz4 v<version>` |

Both tags point to the same signed release commit. GitHub must report the commit
as verified with the trusted publisher name and email. Stable root releases become
Latest; root prereleases and all LZ4 releases use `latest=false`. GitHub generates
notes from each module's preceding tag. The existing closed-PR classifier and
manual backfill classify support-only PRs for release notes.

After both module Releases are verified, the separate docs workflow builds and
publishes the site. Publication and Pages deployment use non-cancelling queues.
The publisher does not run candidate release scripts with signing credentials.

## Recovery and verification

Use **Re-run failed jobs** in the original **Release publication** run. Every
retry revalidates the original successful PR run and attempt, unchanged head and
landed tree. If the validation attempt changed, start a fresh publication run.

For a merged release that never started publication, run **Release publication**
on `master` with its PR number. For the already-merged v1.21.0 preparation:

```sh
gh workflow run release-publish.yml --ref master -f pr=1332
```

Manual recovery uses the same verification as automatic publication. It cannot
publish an unmerged PR, a changed tree, or a head without successful release
validation. No retained merge-queue artifact is required.

Retries recover the signed commit from either existing module tag, checking its
signature, publisher identity, message, original parent and exact tree. Previously
published signed children, including v1.21.0, remain valid for recovery and release
note selection; retries reuse them without moving their tags:

- Neither tag exists: create one signed release commit, then publish both tags.
- One tag exists: reuse its verified signed commit for the missing module tag.
- Correct tag exists, missing Release: create the Release at that tag.
- Both matching tags and Releases exist: verify and reuse them.

Wrong targets, unsigned commits, lightweight/untrusted tags, signature failures,
conflicting Release metadata and API/parsing failures stop the pipeline. Existing
legacy tags pointing to unsigned source commits are not converted or moved.

Verify both commit and tag signatures, for example:

```sh
git fetch --tags origin
git rev-list -n 1 v1.21.0
git rev-list -n 1 lz4/v1.21.0  # Must be the same signed commit.
git verify-commit v1.21.0^{commit}
git tag --verify v1.21.0
git tag --verify lz4/v1.21.0
```

**Release validation** remains manually dispatchable for read-only checks of
`master` or a full historical source SHA reachable from it. It cannot publish,
enter the release environment or receive signing credentials.

## LZ4 pin follow-up

After both releases succeed, open an ordinary PR updating root `go.mod` and every
LZ4 README version, then run `make fix-go-mod-drift` and `make check`. The new tag
must exist before this pin changes; the next root release carries that pin.

Ruleset disablement is never a release shortcut. Any break-glass change requires
explicit repository-owner approval in a public tracking issue, with reason,
actor, tag patterns and time window, preserved audit logs and prompt restoration.

## Release-note classification

The publish command uses GitHub's generated notes, which read `.github/release.yml` and omit PRs labeled `omit-from-release-notes`. **Label support-only release changes** runs pinned `actions/labeler` for each merge queue entry, called by **Label merge queue entry**, and on manual dispatch. It does not run on PR events. Without a merge queue, only manual runs apply the label. Its `.github/labeler.yml` filename union must match every changed filename. Documentation, Go test files, dedicated fixtures/benchmarks, and selected CI/development files qualify, including mixtures of those paths.

Root and LZ4 module manifests, production code, release-controller code, the root Makefile, release-note controls, unknown paths, and mixed support/production PRs stay visible. `internal/tests` can be imported by production code, so its ordinary Go files stay visible too. The dedicated `tests/` tree is omitted entirely, including its importable serialization helpers. The guard reads this same policy for both paths of renames, rejects empty, incomplete or changing file metadata, and checks the actual label after the action. `sync-labels: true` removes the label when a complete classification no longer matches.

Runs are serialized per PR. The workflow, its scripts and its rules come from `master`, without checking out or executing PR code. Only the small queue caller is read from the queue commit. Manual dispatch must run from `master`; its target is confirmed as a PR before checkout or dependency setup. Unconfirmed targets, including ordinary issues, receive no label writes. For confirmed PRs, failed or unexpectedly skipped setup/classification attempts omission-label cleanup without depending on the checkout or installed helper. Failed verification also attempts cleanup. Errors remain visible, and API outages can prevent removal. Before/after snapshot checks do not make classification atomic or race-free.

The `release-notes` environment, used by the labeling job, must allow only `master`
and `gh-readonly-queue/master/*`. It has no secrets and needs no reviewer, so queue
entries do not wait. If Actions event policies restrict the labeling workflows,
permit `merge_group`, `workflow_call` and `workflow_dispatch`.

Before publishing, verify every merged PR since the candidate's preceding version tag whose labels will feed generated notes, including PRs that already carry the omission marker:

1. Recheck each PR using **Actions → Label support-only release changes → Run workflow**, select `master`, and supply `pr_number`. The equivalent command is:

   ```sh
   gh workflow run label-release-notes.yml --ref master -f pr_number=123
   ```

2. Wait for that run to succeed. Confirm its PR number and logged final head/base, file count, snapshot hash and `omit` value. Check that the run describes the PR's final merged contents, not an earlier revision, and inspect the actual PR label and files against the policy. A failed, skipped, pending or outdated run does not establish eligibility; investigate and rerun before publishing.
3. Enqueue the release PR only after these checks. Recheck any PR whose contents or classification changed during verification.

Release publication is asynchronous and does not wait for labeling. The queue classifies its own PR; it does not backfill every earlier merged PR. If manual verification is missed, generated notes can retain omissions or unwanted support entries. Backfills affect future generated notes and do not rewrite published text.

The marker is for GitHub release notes. The local Jira caller runs only workflow code from `master` and skips whole-name `omit-from-release-notes` labeled/unlabeled events, including manual changes. Automatic default-`GITHUB_TOKEN` label mutations do not trigger another label-event workflow. Other Jira events are preserved. Existing Jira copies are not cleaned, and other synchronization paths may restore them.
