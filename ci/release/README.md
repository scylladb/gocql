# Release controller and merged PR handoff

The paired Go module release uses the existing full **Release PR validation**.
After the metadata-only PR merges, a trusted publisher verifies that validation
and the exact landed tree, creates a signed release commit, then publishes both
module tags and Releases. See [RELEASING.md](../../RELEASING.md).

```text
release/VERSION PR -- full release checks --> required review --> merge
                                                                    |
trusted closed-PR event -- verify existing validation and landed tree |
                              |
                              v
                  publisher-signed replacement, same parent and tree
                              |
                              v
                  publish LZ4 --> publish root --> publish docs
```

`native_queue.py prepare` updates only `version` and the two installation
examples. `pr` rejects any other change and requires the exact tested merge tree
to equal the prepared head tree. Optional native merge-queue validation remains
available through `queue` and `retain`; publication does not depend on a queue.

`merged_pr.py` uses the Python standard library, Git and `gh`:

- `handoff` verifies a merged, single-commit upstream release PR, its unchanged
  head and successful `Release PR` workflow and validation job. It verifies the
  landed commit on master's first-parent history and requires its tree to match
  the validated PR head. It records the exact run, attempt and source identity.
- `publish-input` repeats those checks against the same retained identity before
  each publication attempt. A rerun or changed source requires a new handoff.

Publication starts from the trusted `pull_request_target: closed` event. Manual
recovery selects a merged PR number and performs the same checks, including for
PRs merged before this workflow was deployed. Only the final publication step
receives the signing key. Candidate helpers never run with signing credentials.

The Go controller retains the existing per-module remote-state machine and adds
one shared signed commit:

- `preflight` resolves a source SHA reachable from master and checks modules,
  README version, blockers and remote state without signing credentials.
- `validate-source` checks the exact PR/queue candidate before landing.
- `gate` repeats blocker, key and remote-state checks after the release matrix.
- `publish` creates a commit signed with the embedded publisher trust anchor.
  It replaces the landed metadata commit with the same parent and tree, so the
  original metadata commit is absent from the release's ancestry. Both author
  and committer use the signing key's identity. Both signed annotated tags point
  to the replacement. The commit is published through the tags; no branch is pushed.

Retries recover the same signed commit from either existing module tag, checking
its trusted signature, identity, message, parent and tree. Conflicting tags or
unsigned commits fail. Each tag must be annotated, signed by the embedded key,
verified by GitHub and target that same signed commit. GitHub must also report
the commit as verified with the trusted publisher name and email before a
Release is created. Matching tags and Releases are reused; existing tags never move.

Recovery also accepts the former signed-child layout used by v1.21.0. Preceding
release selection reads each signed commit's `Validated-source` trailer, verifies
its parent, tree, identity and signature against that source, and requires the
source to precede the new release. Both layouts remain valid note boundaries.

The trusted certificate and fingerprint are embedded into the publisher binary.
Go proxies and checksum databases cache module tags, so publication preserves
those immutable references. Docs deployment follows verified publication and
uses a separate non-cancelling Pages queue.

Local checks:

```sh
python3 -B -m unittest discover -s ci/release -p 'test_*.py'
go test -race ./ci/release ./ci/docs
make check
```

Tests use disposable Git repositories, temporary signing keys and mocked GitHub
APIs. They cover merged PR identity, successful validation, exact source trees,
manual recovery, failed/missing checks, changed attempts, commit signing, shared
module targets and partial-publication recovery. Hosted PR CI runs the driver
checks separately.
