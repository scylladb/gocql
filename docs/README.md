<!-- Copyright (C) 2026 ScyllaDB -->

# Documentation workflows

[Docs / Build](../.github/workflows/docs.yml) checks documentation with a read-only token. Set `package-pages: false` to check the selected source, or `package-pages: true` to build the complete site and upload the `github-pages` artifact. This workflow does not deploy.

The `python-version` input defaults to `3.15` for current PR checks and site publication. The Release workflow sets it to `3.12` for candidate prechecks because release retries can select historical commits whose dependency locks predate Python 3.15. Interpreter selection is independent of artifact packaging.

[Docs / Build and publish](../.github/workflows/docs-publish.yml) builds that artifact and then calls [Docs / Deploy](../.github/workflows/docs-deploy.yml) to deploy it. Both the master/manual Docs / Publish caller and the release publishing job use this workflow with Pages and OIDC write permissions. PR and release-candidate validation call the read-only builder directly.

| `target` | Check (`package-pages: false`) | Build and publish (`docs-publish.yml`) |
| --- | --- | --- |
| Commit SHA | Build the source at that commit, including an untagged release candidate. | Invalid. |
| Root release tag | Build the source at that tag. | Require a published root GitHub Release, then include it in the Pages site. |
| `all` | Build all versions currently selected for the site. | Rebuild and deploy the selected published versions and `/master`. |
| `master` | Build the current development source. | Refresh `/master` while keeping the published versions. |

[Docs / Publish](../.github/workflows/docs-pages.yml) accepts `all`, `master`, or a published root release tag as its manual target. On pushes to `master`, changes limited to documentation source pages select `master`; changes to docs configuration or tooling select `all`. [Docs / Build PR](../.github/workflows/docs-pr.yml) checks the pull request commit with `package-pages: false`.

GitHub Pages deployments replace the whole site artifact. Each publish target therefore builds a complete site, even when the requested update concerns one version or `/master`.
