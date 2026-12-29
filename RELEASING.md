# Releasing gocql

Releases use a metadata-only pull request and GitHub's native merge queue. The
queue validates the exact proposed source tree. Publication starts automatically
only after that tree lands on `master`. This follows the
[Python driver's release flow](https://github.com/scylladb/python-driver/blob/c5eb02193a1cb620ead97ab84ff8340f23a2bc13/scripts/release/README.md),
adapted to Go modules and the existing paired root/LZ4 publisher.

Do not create release tags or GitHub Releases by hand. Go proxies and checksum
databases cache published versions: never move, replace or delete a published
tag. Correct mistakes with a new version and, if needed, a later `retract`.

## Deploy the pipeline and enable the queue

Merge the workflow/tooling PR before changing the repository's required checks.
Deploying this pipeline introduces `ci/release/version` at the existing release
version; that deployment is an ordinary queue entry and does not publish.

Then configure `master` using the same native queue settings as the Python driver:

- One build entry and one merge entry at a time.
- `REBASE` merges and `ALLGREEN` grouping.
- Check response timeout of 360 minutes, with at least 240 required by the audit.
- Required check **Release queue validation**, restricted to GitHub Actions
  (app ID `15368`). Both PR CI and the queue report this name.
- Preserve existing pull-request reviews, approval-after-last-push, resolved
  review threads, linear history, deletion protection and administrator policies.

The settings audit reads GitHub and prints the two required rule definitions
when configuration is missing. It never changes rules:

```sh
GITHUB_REPOSITORY=scylladb/gocql python3 ci/release/check_settings.py
```

The `release` environment must allow only `master`, where the trusted publication
workflow runs. Queue and PR refs must not receive release credentials. Keep no
required reviewer or wait timer on that environment. Its secrets are:

- `GPG_PRIVATE_KEY`: armored private key matching `ci/release/release-signing-key.asc`.
- `GPG_PASSPHRASE`: passphrase, or empty for the unprotected publisher key.

Trusted fingerprint: `71A6 D227 11CD B7C2 446D 21CF BF4B F97A 8D4D F1AA`.
Rotate the committed public certificate/fingerprint through review before changing
the environment secret. The publisher uses its built-in `GITHUB_TOKEN` for tags
and Releases. Tag rules must allow it to create both release tag patterns.

If Actions event policies restrict bookkeeping workflows, permit
`label-release-notes.yml` to run through `workflow_call` on `merge_group` events,
in addition to its existing closed-PR and manual recovery events. Only that
queue job receives pull-request label-write permission.

## Prepare a release PR

1. Complete readiness checklist [#1068](https://github.com/scylladb/gocql/issues/1068).
   Resolve all open `release-blocker` issues. Automation checks blockers but does
   not replace the content checklist.
2. Merge all driver, CI, documentation and release-tooling changes through
   ordinary reviewed PRs first. A release PR contains version metadata only.
3. Start `release/VERSION` from current `master` and prepare both modules:

   ```sh
   git switch -c release/1.21.0 origin/master
   python3 ci/release/native_queue.py prepare --version 1.21.0
   git add ci/release/version README.md docs/source/quick-start.md
   git commit -m 'Prepare v1.21.0 release'
   ```

4. Open the PR against `master`. Keep exactly one metadata commit. The only
   permitted changes are those generated in the three files above; code,
   workflows, symlinks, executable metadata and unrelated prose are rejected.
5. Wait for **Release PR validation** and normal PR checks, obtain the required
   independent approval, then enqueue the PR through GitHub's merge queue.

Versions are bare canonical v1 SemVer (`1.21.0`, `1.21.0-rc.1`), without a leading
`v`, build metadata or leading zeroes. Versions must increase. Both modules retain
v1 paths; a v2 release needs a separately reviewed module-path migration.

The root continues to require its existing published LZ4 version during release
preparation. Do not pin a version whose LZ4 tag does not exist yet. If converting
an older preparation PR, regenerate it with the tracking file and
`release/VERSION` branch instead of merging its examples independently.

## Validation and publication

**Release PR** checks the prepared metadata and the exact PR merge candidate.
It runs root and LZ4 unit tests on amd64 and arm64, linting, the full ScyllaDB and
Cassandra matrix on both architectures, the external GoCQL driver compatibility
matrix, release helper tests and the candidate documentation build.

**Release queue** validates GitHub's actual `merge_group` SHA. It requires a
single upstream release PR, its unchanged head and a successful GitHub Actions
**Release PR validation** on that head. It compares the PR merge tree with the
actual queue tree and repeats the complete release checks there. Ordinary queue
entries retain the build and full amd64 integration checks. Every queue entry
runs integration coverage and release-note classification before the required
**Release queue validation** gate can pass.

Validation jobs never enter the `release` environment or receive signing keys.
A successful queue run retains its result and, for a release, the source Git
bundle and identities for 90 days. Source identity includes producer run/attempt,
base SHA, queue SHA/tree, source PR/head and prepared version.

**Release publication** starts only from a successful upstream **Release queue**
`workflow_run`. Trusted default-branch code verifies the producer workflow path,
event, repository, SHA, attempt and exact retained artifact. It waits for the
source PR to merge and for `master`'s first-parent history after the queue base
to contain the recorded landed commit with the exact tested tree. This supports
rebase merges that change commit SHAs. Removed entries, wrong trees and unlanded
candidates cannot publish. No job pushes a source branch or queue ref.

After landing, the trusted Go controller rechecks module metadata, blockers and
remote state, then publishes and verifies LZ4 before root:

| Module | Module path | Signed annotated tag | Release title |
| --- | --- | --- | --- |
| Root | `github.com/gocql/gocql` | `v<version>` | `v<version>` |
| LZ4 | `github.com/scylladb/gocql/lz4` | `lz4/v<version>` | `lz4 v<version>` |

Both tags point to the landed metadata commit, whose tree was validated by the
queue. Requiring one metadata-only commit also avoids the workflow-changing tag
push rejected during the previous release. Stable root releases become Latest;
root prereleases and all LZ4 releases use `latest=false`. GitHub generates notes
from each module's preceding tag and omits support-only PRs classified by the
queue. The existing closed-PR classifier and manual backfill remain available.

After both module Releases are verified, the separate docs workflow builds and
publishes the site. Publication and Pages deployment use non-cancelling queues;
validation can cancel superseded runs. The publisher does not run candidate
release scripts with signing credentials.

## Recovery and verification

Use **Re-run failed jobs** in the original **Release publication** run. The
handoff has a 30-minute job timeout, including a 25-minute landing poll. If GitHub
lands the tree later, retry the original handoff. Successful ordinary queue runs
finish publication without entering the release environment.

Every publication retry revalidates the original producer and landed source.
Each module resumes from its verified remote state:

- Missing tag and Release: create the signed tag and Release.
- Correct signed tag at the exact landed SHA, missing Release: create the Release.
- Matching verified tag and Release: succeed without recreating either.

Wrong targets, lightweight/untrusted tags, signature failures, conflicting
Release metadata, API/parsing failures and expired/missing artifacts stop the
pipeline. Never repair an uncertain public state by moving a tag or substituting
a fresh queue artifact. Inspect the original run and remote state first.

Verify both tag signatures and their landed commit, for example:

```sh
git fetch --tags origin
git cat-file -t v1.21.0
git rev-list -n 1 v1.21.0
git tag --verify v1.21.0
# Repeat for lz4/v1.21.0.
```

**Release validation** remains manually dispatchable for read-only checks of
`master` or a full historical SHA reachable from it. It cannot publish, enter the
release environment or receive signing credentials. There is no manual
publication dispatch in the permanent pipeline.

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
