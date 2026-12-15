# Release controller and native queue handoff

The paired Go module release follows the Python driver's native merge-queue
model: metadata-only release PR, read-only validation of the exact queue tree,
verified landing, then automatic publication. See [RELEASING.md](../../RELEASING.md)
for setup, preparation, checks and recovery.

```text
release/VERSION PR -- full release checks --> required review
                                                |
                                                v
native merge_group -- full release checks --> Release queue validation
                                                |
                         retained source + identities, no signing credentials
                                                |
                                                v
trusted workflow_run -- verify producer --> wait for exact landed tree
                                                |
                                                v
                                    publish LZ4 --> publish root --> publish docs
```

`version` records the last prepared release version. `native_queue.py prepare`
updates only that file and the two installation examples. PR and queue validation
reject any diff that differs from this generated change. A single release commit
prevents inherited workflow edits from becoming the tag target.

`native_queue.py` uses only the Python standard library, Git and `gh`:

- `pr` validates the upstream release PR, version and exact PR merge tree.
- `queue` validates the native single-entry queue identity and successful source
  PR check. It exports the actual queue SHA/tree and a Git bundle.
- `retain` marks the exact run/attempt result validated after all queue gates pass.
- `handoff` verifies the successful upstream producer, inventory and retained
  source, then waits for the rebased landed commit with that tested tree.
- `publish-input` rechecks the same producer and landed source on each retry.

Publisher jobs run these helpers from the trusted default-branch workflow SHA.
Candidate Git objects are read and verified, never used as publisher helper code.
Only the final publication step receives the private signing key. No native queue
or PR ref can enter the release environment.

The existing Go controller retains its signing trust anchor and per-module
remote-state machine:

- `preflight` resolves a full SHA reachable from master and checks source modules,
  README version, blockers and remote tag/Release state. It is used after landing
  and by the read-only historical validation workflow.
- `validate-source` checks an exact checked-out PR/queue candidate, including tidy
  module metadata, README version, blockers and remote state, without requiring
  that unlanded SHA to be reachable from master.
- `gate` repeats blocker, key and remote-state checks after the release matrix.
- `publish` rechecks blockers, signs tags and publishes LZ4 before root. Existing
  matching signed tags and Releases are verified and reused on retries.

`release-signing-key.asc` and `release-signing-key.fingerprint` are embedded into
the trusted publisher binary. Each tag must be annotated, signed by that key,
verified by GitHub and target the exact landed commit. Conflicting public state
fails; published tags are never moved or replaced.

Unlike Python distributions, Go modules are published by their tags and have no
wheel/package upload stage. Retaining the tested source and checking both signed
module tags preserves the existing Go proxy and checksum-database immutability
contract. Docs deployment follows verified publication and uses a separate
non-cancelling Pages queue.

Local checks:

```sh
python3 -m unittest discover -s ci/release -p 'test_*.py'
go test -race ./ci/release ./ci/docs
make check
```

Tests use disposable Git repositories and mocked GitHub APIs. They cover metadata
scope, producer and artifact identity, failed/missing PR checks, changed heads,
rebase landing, later master commits, removed entries, mismatched trees and
publication retries. Hosted CI runs the complete architecture and server matrices.
The settings audit is read-only; deploy workflows before requiring its queue gate.
