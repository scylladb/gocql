# Jira synchronization

`pr-event-record.yml` records PR events in a `pr-event` artifact. It has no
repository token permissions, checks out no code and receives no secrets.
`call_jira_sync.yml` consumes completed recorder runs through the pinned
`scylladb/github-automation` reader and Jira sync workflows.

The reader checks that the PR belongs to the recorder run's head repository and
branch before forwarding an event. Jira sync reads the PR's current state from
the GitHub API. Update the reader and sync workflow references together.

## Required secret

The repository must have access to `USER_AND_KEY_FOR_JIRA_AUTOMATION`, a repository
or organization Actions secret containing Jira authentication in `user:token`
format. An organization secret must include this repository in its access policy.
An empty or unavailable secret fails synchronization; a workflow update cannot
restore the credential.

## Replay a missed event

GitHub does not run `pull_request` workflows for PRs with merge conflicts or a
skip directive in the head commit. Fork workflow approval can also delay the
recorder. The recorder must exist on each branch targeted by PRs that need Jira
synchronization.

After this workflow is on the default branch, a maintainer can open **Actions →
Sync Jira Based on PR Events → Run workflow** to replay an event. Supply the PR
number and action, plus the label for `labeled`/`unlabeled` or reviewer for
`review_requested`. Select the default branch. Replaying an event performs real
Jira synchronization, so use it only for an event that needs to be processed.
