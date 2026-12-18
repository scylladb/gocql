// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a license that can be found in the LICENSE file.

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func signingRepository(t *testing.T) (gitRepository, *trustedKey, string) {
	t.Helper()
	if _, err := exec.LookPath("gpg"); err != nil {
		t.Skip("gpg is required for signing integration tests")
	}
	t.Chdir(t.TempDir())
	repo := gitRepository{runner: execCommandRunner{}}
	git := func(args ...string) string {
		t.Helper()
		out, err := repo.git(context.Background(), args...)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(out)
	}
	git("init", "-b", "master")
	git("config", "user.name", "Original author")
	git("config", "user.email", "original@example.invalid")
	git("config", "commit.gpgsign", "false")
	git("config", "tag.gpgsign", "false")
	git("commit", "--allow-empty", "--no-gpg-sign", "-m", "previous source")
	if err := os.WriteFile("source", []byte("validated release tree\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	git("add", "source")
	git("commit", "--no-gpg-sign", "-m", "landed release metadata")
	source := git("rev-parse", "HEAD")
	key := &trustedKey{runner: execCommandRunner{}, home: t.TempDir(), name: "scylla-publisher", email: "publisher@example.invalid"}
	ctx := context.Background()
	if _, err := key.gpg(ctx, nil, "--passphrase", "", "--quick-generate-key", key.name+" <"+key.email+">", "ed25519", "sign", "0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = exec.Command("gpgconf", "--homedir", key.home, "--kill", "gpg-agent").Run() })
	listing, err := key.gpg(ctx, nil, "--with-colons", "--list-secret-keys")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(listing, "\n") {
		fields := strings.Split(line, ":")
		if len(fields) > 9 && fields[0] == "fpr" {
			key.fingerprint = fields[9]
			break
		}
	}
	private, err := key.gpg(ctx, nil, "--armor", "--export-secret-keys", key.fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GPG_PRIVATE_KEY", private)
	t.Setenv("GPG_PASSPHRASE", "")
	// The release signer must override any inherited developer identity.
	t.Setenv("GIT_AUTHOR_NAME", "Other author")
	t.Setenv("GIT_AUTHOR_EMAIL", "other@example.invalid")
	t.Setenv("GIT_COMMITTER_NAME", "Other committer")
	t.Setenv("GIT_COMMITTER_EMAIL", "other@example.invalid")
	return repo, key, source
}

func TestReleaseCommitReplacesTheValidatedMetadataCommit(t *testing.T) {
	repo, key, source := signingRepository(t)
	ctx := context.Background()
	target, err := createReleaseCommit(ctx, repo, key, source, "1.21.0")
	if err != nil {
		t.Fatal(err)
	}
	if target == source {
		t.Fatal("publisher did not create a release commit")
	}
	if err := verifyReleaseCommit(ctx, repo, key, source, target, "1.21.0"); err != nil {
		t.Fatal(err)
	}
	sourceParent, err := repo.git(ctx, "show", "-s", "--format=%P", source)
	if err != nil {
		t.Fatal(err)
	}
	targetParent, err := repo.git(ctx, "show", "-s", "--format=%P", target)
	if err != nil || targetParent != sourceParent {
		t.Fatalf("release parent = %q, %v; want original parent %q", targetParent, err, sourceParent)
	}
	ancestor, err := repo.isAncestorOf(ctx, source, target)
	if err != nil || ancestor {
		t.Fatalf("original metadata commit must not be in release ancestry: ancestor=%t, err=%v", ancestor, err)
	}
	master, err := repo.resolve(ctx, "master")
	if err != nil || master != source {
		t.Fatal("signing changed master")
	}
	if err := verifyReleaseCommit(ctx, repo, key, source, target, "1.22.0"); err == nil {
		t.Fatal("accepted a commit for another version")
	}
	if err := verifyReleaseCommit(ctx, repo, key, target, target, "1.21.0"); err == nil {
		t.Fatal("accepted a commit with the wrong validated parent")
	}
	wrongKey := *key
	wrongKey.fingerprint = strings.Repeat("A", 40)
	if err := verifyReleaseCommit(ctx, repo, &wrongKey, source, target, "1.21.0"); err == nil {
		t.Fatal("accepted a signature from another key")
	}
	tree, _ := repo.git(ctx, "rev-parse", source+"^{tree}")
	t.Setenv("GIT_AUTHOR_NAME", key.name)
	t.Setenv("GIT_AUTHOR_EMAIL", key.email)
	t.Setenv("GIT_COMMITTER_NAME", key.name)
	t.Setenv("GIT_COMMITTER_EMAIL", key.email)
	unsigned, err := repo.git(ctx, "commit-tree", strings.TrimSpace(tree), "-p", strings.TrimSpace(sourceParent), "-m", releaseCommitMessage("1.21.0", source))
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyReleaseCommit(ctx, repo, key, source, strings.TrimSpace(unsigned), "1.21.0"); err == nil || !strings.Contains(err.Error(), "signature") {
		t.Fatalf("expected signature failure for an otherwise matching unsigned commit: %v", err)
	}
}

func TestReleaseCommitRejectsRootAndMergeSources(t *testing.T) {
	repo, key, source := signingRepository(t)
	ctx := context.Background()
	tree, err := repo.git(ctx, "rev-parse", source+"^{tree}")
	if err != nil {
		t.Fatal(err)
	}
	root, err := repo.git(ctx, "commit-tree", strings.TrimSpace(tree), "-m", "root source")
	if err != nil {
		t.Fatal(err)
	}
	merge, err := repo.git(ctx, "commit-tree", strings.TrimSpace(tree), "-p", source, "-p", strings.TrimSpace(root), "-m", "merge source")
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{root, merge} {
		if _, err := createReleaseCommit(ctx, repo, key, strings.TrimSpace(invalid), "1.21.0"); err == nil {
			t.Fatal("accepted source without exactly one parent")
		}
	}
}

type moduleTagAPI struct {
	fakeAPI
	tags map[string]tagInfo
}

func (a moduleTagAPI) tag(_ context.Context, name string) (tagInfo, bool, error) {
	value, exists := a.tags[name]
	return value, exists, nil
}

func TestPartialPublicationReusesOneSignedCommitForBothModules(t *testing.T) {
	for _, layout := range []string{"replacement", "legacy-child"} {
		t.Run(layout, func(t *testing.T) {
			repo, key, source := signingRepository(t)
			ctx := context.Background()
			var target string
			var err error
			if layout == "legacy-child" {
				tree, treeErr := repo.git(ctx, "rev-parse", source+"^{tree}")
				if treeErr != nil {
					t.Fatal(treeErr)
				}
				target, err = key.signGit(ctx, "commit-tree", "-S", strings.TrimSpace(tree), "-p", source, "-m", releaseCommitMessage("1.21.0", source))
				target = strings.TrimSpace(target)
			} else {
				target, err = createReleaseCommit(ctx, repo, key, source, "1.21.0")
			}
			if err != nil {
				t.Fatal(err)
			}
			candidates, _ := releaseCandidates("1.21.0")
			remote := t.TempDir()
			if _, err := repo.git(ctx, "init", "--bare", remote); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.git(ctx, "remote", "add", "origin", remote); err != nil {
				t.Fatal(err)
			}
			api := moduleTagAPI{tags: map[string]tagInfo{}}
			for _, c := range candidates {
				if _, err := key.signGit(ctx, "tag", "--sign", "--annotate", c.tag, target, "-m", c.title); err != nil {
					t.Fatal(err)
				}
				if _, err := repo.git(ctx, "push", "origin", "refs/tags/"+c.tag); err != nil {
					t.Fatal(err)
				}
				api.tags[c.tag] = tagInfo{Target: target, Annotated: true, Verified: true}
				got, err := existingReleaseTarget(ctx, repo, key, api, source, candidates)
				if err != nil || got != target {
					t.Fatalf("recovery target = %q, %v; want existing signed commit %s", got, err, target)
				}
			}
			api.tags[candidates[1].tag] = tagInfo{Target: source, Annotated: true, Verified: true}
			if _, err := existingReleaseTarget(ctx, repo, key, api, source, candidates); err == nil {
				t.Fatal("accepted module tags pointing to different commits")
			}
			// Both layouts must remain usable as the preceding release for new replacements.
			tree, err := repo.git(ctx, "rev-parse", source+"^{tree}")
			if err != nil {
				t.Fatal(err)
			}
			nextSource, err := repo.git(ctx, "commit-tree", strings.TrimSpace(tree), "-p", source, "-m", "next release metadata")
			if err != nil {
				t.Fatal(err)
			}
			nextTarget, err := createReleaseCommit(ctx, repo, key, strings.TrimSpace(nextSource), "1.22.0")
			if err != nil {
				t.Fatal(err)
			}
			for _, previous := range candidates {
				next, _ := newCandidate(previous.module, "1.22.0")
				got, err := previousTag(ctx, repo, key, next, nextTarget)
				if err != nil || got != previous.tag {
					t.Fatalf("notes start = %q, %v; want %s", got, err, previous.tag)
				}
			}
		})
	}
}

func TestGitHubMustVerifyPublisherCommit(t *testing.T) {
	target := strings.Repeat("a", 40)
	key := &trustedKey{name: "ScyllaDB Publisher", email: "publish.code@scylladb.com"}
	for _, tc := range []struct {
		sha, name string
		verified  bool
		wantError bool
	}{
		{target, key.name, true, false},
		{target, key.name, false, true},
		{target, "another-user", true, true},
		{strings.Repeat("b", 40), key.name, true, true},
	} {
		t.Run(fmt.Sprintf("%s-%t-%s", tc.name, tc.verified, tc.sha[:4]), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/repos/scylladb/gocql/commits/"+target {
					t.Errorf("unexpected request: %s", r.URL.Path)
				}
				fmt.Fprintf(w, `{"sha":%q,"commit":{"author":{"name":%q,"email":%q},"committer":{"name":%q,"email":%q},"verification":{"verified":%t}}}`, tc.sha, tc.name, key.email, tc.name, key.email, tc.verified)
			}))
			defer server.Close()
			api, _ := newGitHubAPI(server.URL, "scylladb/gocql", "test-token")
			if err := api.verifyPublishedCommit(context.Background(), target, key); (err != nil) != tc.wantError {
				t.Fatalf("verification error = %v, want error = %t", err, tc.wantError)
			}
		})
	}
}

func TestPreviousTagIgnoresUnrelatedAndUnsignedPublisherCommits(t *testing.T) {
	repo, key, source := signingRepository(t)
	ctx := context.Background()
	tree, err := repo.git(ctx, "rev-parse", source+"^{tree}")
	if err != nil {
		t.Fatal(err)
	}
	unrelatedRoot, err := repo.git(ctx, "commit-tree", strings.TrimSpace(tree), "-m", "unrelated root")
	if err != nil {
		t.Fatal(err)
	}
	unrelated, err := repo.git(ctx, "commit-tree", strings.TrimSpace(tree), "-p", strings.TrimSpace(unrelatedRoot), "-m", "unrelated source")
	if err != nil {
		t.Fatal(err)
	}
	unsigned, err := repo.git(ctx, "commit-tree", strings.TrimSpace(tree), "-p", source, "-m", releaseCommitMessage("1.21.2", source))
	if err != nil {
		t.Fatal(err)
	}
	for _, release := range []struct {
		version, source string
	}{
		{"1.21.0", source},
		{"1.21.1", strings.TrimSpace(unrelated)},
		{"1.21.2", ""}, // Signed tags alone do not make an unsigned commit eligible.
		{"1.23.0", source},
	} {
		target := strings.TrimSpace(unsigned)
		if release.source != "" {
			target, err = createReleaseCommit(ctx, repo, key, release.source, release.version)
			if err != nil {
				t.Fatal(err)
			}
		}
		candidates, _ := releaseCandidates(release.version)
		for _, c := range candidates {
			if _, err := key.signGit(ctx, "tag", "--sign", "--annotate", c.tag, target, "-m", c.title); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, module := range []string{"root", "lz4"} {
		c, _ := newCandidate(module, "1.22.0")
		previous, _ := newCandidate(module, "1.21.0")
		got, err := previousTag(ctx, repo, key, c, source)
		if err != nil || got != previous.tag {
			t.Fatalf("%s previous tag = %q, %v; want %s", module, got, err, previous.tag)
		}
		c, _ = newCandidate(module, "1.20.0")
		if _, err := previousTag(ctx, repo, key, c, source); err == nil {
			t.Fatalf("%s accepted a tag newer than the release", module)
		}
	}
}
