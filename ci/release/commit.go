// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a license that can be found in the LICENSE file.

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func releaseCommitMessage(version, source string) string {
	return fmt.Sprintf("Release v%s\n\nValidated-source: %s", version, source)
}

func releaseSourceParent(ctx context.Context, repo gitRepository, source string) (string, error) {
	if err := validateSHA(source); err != nil {
		return "", err
	}
	parents, err := repo.git(ctx, "show", "-s", "--format=%P", source)
	if err != nil {
		return "", err
	}
	values := strings.Fields(parents)
	if len(values) != 1 {
		return "", fmt.Errorf("validated release source must have exactly one parent")
	}
	return values[0], nil
}

// Replace the validated metadata commit with a publisher-signed commit having
// the same parent and tree. Publishing it through the module tags leaves master
// intact and excludes the original metadata commit from the release's ancestry.
func createReleaseCommit(ctx context.Context, repo gitRepository, key *trustedKey, source, version string) (string, error) {
	parent, err := releaseSourceParent(ctx, repo, source)
	if err != nil {
		return "", err
	}
	tree, err := repo.git(ctx, "rev-parse", source+"^{tree}")
	if err != nil {
		return "", err
	}
	result, err := key.signGit(ctx, "commit-tree", "-S", strings.TrimSpace(tree), "-p", parent, "-m", releaseCommitMessage(version, source))
	if err != nil {
		return "", fmt.Errorf("create signed release commit: %w", err)
	}
	target := strings.TrimSpace(result)
	if err := verifyReleaseCommit(ctx, repo, key, source, target, version); err != nil {
		return "", err
	}
	return target, nil
}

func verifyReleaseCommit(ctx context.Context, repo gitRepository, key *trustedKey, source, target, version string) error {
	if err := validateSHA(target); err != nil {
		return err
	}
	parent, err := releaseSourceParent(ctx, repo, source)
	if err != nil {
		return err
	}
	parents, err := repo.git(ctx, "show", "-s", "--format=%P", target)
	if err != nil {
		return err
	}
	// Already published children (including v1.21.0) remain immutable and can
	// still be recovered. New releases always copy the source's original parent.
	if got := strings.TrimSpace(parents); got != parent && got != source {
		return fmt.Errorf("release commit must preserve the validated source's sole parent (or use the legacy child layout)")
	}
	sourceTree, err := repo.git(ctx, "rev-parse", source+"^{tree}")
	if err != nil {
		return err
	}
	targetTree, err := repo.git(ctx, "rev-parse", target+"^{tree}")
	if err != nil {
		return err
	}
	if strings.TrimSpace(sourceTree) != strings.TrimSpace(targetTree) {
		return fmt.Errorf("release commit tree differs from validated source")
	}
	identity, err := repo.git(ctx, "show", "-s", "--format=%an%n%ae%n%cn%n%ce%n%B", target)
	want := strings.Join([]string{key.name, key.email, key.name, key.email, releaseCommitMessage(version, source)}, "\n")
	if err != nil {
		return err
	}
	if strings.TrimSpace(identity) != want {
		return fmt.Errorf("release commit identity or message differs from the trusted publisher")
	}
	verification, err := repo.runner.run(ctx, command{name: "git", args: []string{"verify-commit", "--raw", target}, env: []string{"GNUPGHOME=" + key.home}})
	if err != nil {
		return fmt.Errorf("verify release commit signature: %w", err)
	}
	if !containsValidSignature(verification, key.fingerprint) {
		return fmt.Errorf("release commit is not signed by trusted key %s", key.fingerprint)
	}
	return nil
}

// A partial publication already fixes the shared release commit. Verify it and
// reuse it instead of creating a second signed commit for the other module.
func existingReleaseTarget(ctx context.Context, repo gitRepository, key *trustedKey, api releaseAPI, source string, candidates []candidate) (string, error) {
	target := ""
	verifier := gitTagVerifier{repo: repo, key: key}
	for _, c := range candidates {
		tag, exists, err := api.tag(ctx, c.tag)
		if err != nil {
			return "", err
		}
		if !exists {
			continue
		}
		if !tag.Annotated || !tag.Verified {
			return "", fmt.Errorf("existing tag %s must be annotated and verified", c.tag)
		}
		if target != "" && target != tag.Target {
			return "", fmt.Errorf("module tags target different release commits")
		}
		if err := verifier.verifyRemoteTag(c.tag); err != nil {
			return "", err
		}
		if err := verifyReleaseCommit(ctx, repo, key, source, tag.Target, c.version); err != nil {
			return "", err
		}
		target = tag.Target
	}
	if target == "" {
		return source, nil
	}
	return target, nil
}

func (k *trustedKey) signGit(ctx context.Context, args ...string) (string, error) {
	if err := k.importPrivate(ctx, []byte(os.Getenv("GPG_PRIVATE_KEY"))); err != nil {
		return "", err
	}
	directory, err := os.MkdirTemp("", "gocql-release-sign-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(directory)
	passphraseFile := filepath.Join(directory, "passphrase")
	if err := os.WriteFile(passphraseFile, []byte(os.Getenv("GPG_PASSPHRASE")), 0o600); err != nil {
		return "", err
	}
	wrapper, err := writeGPGWrapper(directory)
	if err != nil {
		return "", err
	}
	configuration := []string{
		"-c", "user.name=" + k.name, "-c", "user.email=" + k.email,
		"-c", "user.signingkey=" + k.fingerprint, "-c", "gpg.format=openpgp",
		"-c", "gpg.program=" + wrapper,
	}
	return k.runner.run(ctx, command{name: "git", args: append(configuration, args...), env: []string{
		"GNUPGHOME=" + k.home, "GPG_PASSPHRASE_FILE=" + passphraseFile,
		"GIT_AUTHOR_NAME=" + k.name, "GIT_AUTHOR_EMAIL=" + k.email,
		"GIT_COMMITTER_NAME=" + k.name, "GIT_COMMITTER_EMAIL=" + k.email,
	}})
}
