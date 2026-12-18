// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a license that can be found in the LICENSE file.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
)

// Exercise real Git/GPG publication and retries against a local bare remote.
// Only the GitHub API and gh release create are replaced.
type publicationServer struct {
	mu         sync.Mutex
	repo       gitRepository
	releases   map[string]releaseInfo
	notesStart map[string]string
	latest     string
	key        *trustedKey
	failOnce   bool
}

func (s *publicationServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/repos/scylladb/gocql/")
	var value any
	switch {
	case path == "issues":
		value = []any{}
	case strings.HasPrefix(path, "git/ref/tags/"):
		name := strings.TrimPrefix(path, "git/ref/tags/")
		ref, err := s.repo.git(r.Context(), "ls-remote", "origin", "refs/tags/"+name)
		if err != nil || strings.TrimSpace(ref) == "" {
			http.NotFound(w, r)
			return
		}
		value = map[string]any{"object": map[string]string{"type": "tag", "sha": strings.Fields(ref)[0]}}
	case strings.HasPrefix(path, "git/tags/"):
		object := strings.TrimPrefix(path, "git/tags/")
		target, err := s.repo.resolve(r.Context(), object)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		value = map[string]any{"object": map[string]string{"type": "commit", "sha": target}, "verification": map[string]bool{"verified": true}}
	case strings.HasPrefix(path, "commits/"):
		target := strings.TrimPrefix(path, "commits/")
		identity := map[string]string{"name": s.key.name, "email": s.key.email}
		value = map[string]any{"sha": target, "commit": map[string]any{"author": identity, "committer": identity, "verification": map[string]bool{"verified": true}}}
	case strings.HasPrefix(path, "releases/"):
		tag := strings.TrimPrefix(path, "releases/tags/")
		if path == "releases/latest" {
			tag = s.latest
		}
		release, exists := s.releases[tag]
		if !exists {
			http.NotFound(w, r)
			return
		}
		value = release
	default:
		http.Error(w, "unexpected API request: "+path, http.StatusInternalServerError)
		return
	}
	_ = json.NewEncoder(w).Encode(value)
}

func (s *publicationServer) run(ctx context.Context, cmd command) (string, error) {
	if cmd.name != "gh" {
		return (execCommandRunner{}).run(ctx, cmd)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(cmd.args) < 3 || cmd.args[0] != "release" || cmd.args[1] != "create" {
		return "", errors.New("unexpected gh command")
	}
	if s.failOnce {
		s.failOnce = false
		return "", errors.New("simulated failure after first tag push")
	}
	candidate := candidate{tag: cmd.args[2]}
	title := ""
	for i, arg := range cmd.args {
		if arg == "--title" {
			title = cmd.args[i+1]
		}
		if arg == "--notes-start-tag" {
			if s.notesStart == nil {
				s.notesStart = make(map[string]string)
			}
			s.notesStart[candidate.tag] = cmd.args[i+1]
		}
		if arg == "--latest" {
			s.latest = candidate.tag
		}
	}
	s.releases[candidate.tag] = releaseInfo{TagName: candidate.tag, Name: title, ID: int64(len(s.releases) + 1)}
	return "", nil
}

func TestPublishRecoversAfterFirstTagAndUsesPreviousReleaseForNotes(t *testing.T) {
	repo, key, source := signingRepository(t)
	private := os.Getenv("GPG_PRIVATE_KEY")
	ctx := context.Background()
	public, err := key.gpg(ctx, nil, "--armor", "--export", key.fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	originalPublic, originalFingerprint := trustedPublicKey, trustedFingerprint
	trustedPublicKey, trustedFingerprint = []byte(public), []byte(key.fingerprint)
	t.Cleanup(func() { trustedPublicKey, trustedFingerprint = originalPublic, originalFingerprint })
	remote := t.TempDir()
	parent, err := releaseSourceParent(ctx, repo, source)
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"init", "--bare", remote}, {"remote", "add", "origin", remote},
		{"tag", "v1.20.0", parent}, {"tag", "lz4/v1.20.0", parent},
		{"push", "origin", "master", "--tags"},
	} {
		if _, err := repo.git(ctx, args...); err != nil {
			t.Fatal(err)
		}
	}
	stub := &publicationServer{repo: repo, releases: map[string]releaseInfo{}, key: key, failOnce: true}
	server := httptest.NewServer(stub)
	defer server.Close()
	env := environment{version: "1.21.0", target: source, repository: "scylladb/gocql", apiURL: server.URL, apiToken: "test-token", blockerToken: "test-token"}
	candidates, _ := releaseCandidates(env.version)
	if err := publish(ctx, stub, env, candidates); err == nil || !strings.Contains(err.Error(), "simulated failure") {
		t.Fatalf("first publication should fail after creating one tag: %v", err)
	}
	first, err := repo.resolve(ctx, "refs/tags/lz4/v1.21.0")
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyReleaseCommit(ctx, repo, key, source, first, env.version); err != nil {
		t.Fatal(err)
	}
	if err := publish(ctx, stub, env, candidates); err != nil {
		t.Fatal(err)
	}
	root, err := repo.resolve(ctx, "refs/tags/v1.21.0")
	if err != nil || root != first {
		t.Fatalf("module targets differ: root=%s lz4=%s err=%v", root, first, err)
	}
	t.Setenv("GPG_PRIVATE_KEY", "")
	if err := publish(ctx, stub, env, candidates); err != nil {
		t.Fatalf("completed publication should not need the private key: %v", err)
	}
	master, err := repo.resolve(ctx, "master")
	if err != nil || master != source {
		t.Fatal("publication modified master")
	}
	// The next source is on master; the previous publisher commit is reachable
	// only through its tags, so a --merged filter would omit it from the notes.
	t.Setenv("GPG_PRIVATE_KEY", private)
	tree, err := repo.git(ctx, "rev-parse", source+"^{tree}")
	if err != nil {
		t.Fatal(err)
	}
	next, err := repo.git(ctx, "commit-tree", strings.TrimSpace(tree), "-p", source, "-m", "next validated release")
	if err != nil {
		t.Fatal(err)
	}
	next = strings.TrimSpace(next)
	if _, err := repo.git(ctx, "update-ref", "refs/heads/master", next, source); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.git(ctx, "push", "origin", "master"); err != nil {
		t.Fatal(err)
	}
	env.version, env.target = "1.22.0", next
	candidates, _ = releaseCandidates(env.version)
	if err := publish(ctx, stub, env, candidates); err != nil {
		t.Fatal(err)
	}
	stub.mu.Lock()
	defer stub.mu.Unlock()
	for tag, want := range map[string]string{
		"v1.21.0": "v1.20.0", "lz4/v1.21.0": "lz4/v1.20.0",
		"v1.22.0": "v1.21.0", "lz4/v1.22.0": "lz4/v1.21.0",
	} {
		if got := stub.notesStart[tag]; got != want {
			t.Errorf("release %s starts notes at %s, want %s", tag, got, want)
		}
	}
}
