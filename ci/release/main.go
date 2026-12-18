package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"
)

type environment struct {
	version, target, mode                   string
	dispatchRef, repository, apiURL         string
	apiToken, blockerToken, output, summary string
}

func main() {
	if err := run(context.Background(), os.Args[1:], execCommandRunner{}); err != nil {
		fmt.Fprintf(os.Stderr, "release validation failed: %v\n", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, args []string, runner commandRunner) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: go run ./ci/release <preflight|validate-source|gate|publish>")
	}
	env := environment{
		version: os.Getenv("RELEASE_VERSION"), target: os.Getenv("RELEASE_TARGET_COMMIT"),
		mode:        os.Getenv("RELEASE_MODE"),
		dispatchRef: os.Getenv("RELEASE_DISPATCH_REF"), repository: os.Getenv("GITHUB_REPOSITORY"), apiURL: os.Getenv("GITHUB_API_URL"),
		apiToken: os.Getenv("GH_TOKEN"), blockerToken: os.Getenv("RELEASE_QUERY_TOKEN"), output: os.Getenv("GITHUB_OUTPUT"), summary: os.Getenv("GITHUB_STEP_SUMMARY"),
	}
	if env.target == "" {
		env.target = os.Getenv("RELEASE_TARGET")
	}
	candidates, err := releaseCandidates(env.version)
	if err != nil {
		return err
	}
	switch args[0] {
	case "preflight":
		return preflight(ctx, runner, env, candidates)
	case "validate-source":
		if err := validateSHA(env.target); err != nil {
			return err
		}
		current, err := (gitRepository{runner: runner}).resolve(ctx, "HEAD")
		if err != nil {
			return fmt.Errorf("resolve source checkout: %w", err)
		}
		if !strings.EqualFold(current, env.target) {
			return fmt.Errorf("source checkout must match candidate %s (got %s)", env.target, current)
		}
		api, err := newGitHubAPI(env.apiURL, env.repository, env.apiToken)
		if err != nil {
			return err
		}
		if err := checkBlockers(ctx, api); err != nil {
			return err
		}
		env.mode = "validate"
		return validateSource(ctx, runner, env, candidates, api, current)
	case "gate":
		if err := validateSHA(env.target); err != nil {
			return err
		}
		return gate(ctx, runner, env, candidates)
	case "publish":
		if err := validateSHA(env.target); err != nil {
			return err
		}
		return publish(ctx, runner, env, candidates)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func releaseCandidates(version string) ([]candidate, error) {
	result := make([]candidate, 0, 2)
	for _, module := range []string{"lz4", "root"} {
		c, err := newCandidate(module, version)
		if err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, nil
}

func preflight(ctx context.Context, runner commandRunner, env environment, candidates []candidate) error {
	if env.dispatchRef != "refs/heads/master" {
		return fmt.Errorf("release workflow must be dispatched from master, got %q", env.dispatchRef)
	}
	if err := validateReleaseMode(env.mode); err != nil {
		return err
	}
	api, err := newGitHubAPI(env.apiURL, env.repository, env.apiToken)
	if err != nil {
		return err
	}
	if err := checkBlockers(ctx, api); err != nil {
		return err
	}
	repo := gitRepository{runner: runner}
	resolved, err := resolveTarget(ctx, repo, env.target)
	if err != nil {
		return err
	}
	return validateSource(ctx, runner, env, candidates, api, resolved)
}

func validateSource(ctx context.Context, runner commandRunner, env environment, candidates []candidate, api releaseAPI, resolved string) error {
	repo := gitRepository{runner: runner}
	for _, c := range candidates {
		if err := validateModuleFile(c); err != nil {
			return err
		}
		if err := validateRootREADME(c); err != nil {
			return err
		}
		goArgs := []string{}
		if c.directory != "." {
			goArgs = append(goArgs, "-C", c.directory)
		}
		if _, err := runner.run(ctx, command{name: "go", args: append(append([]string{}, goArgs...), "mod", "tidy", "-diff")}); err != nil {
			return fmt.Errorf("%s module metadata is not tidy: %w", c.module, err)
		}
		if _, err := runner.run(ctx, command{name: "go", args: append(append([]string{}, goArgs...), "mod", "verify")}); err != nil {
			return fmt.Errorf("%s module verification failed: %w", c.module, err)
		}
	}
	key, err := loadTrustedKey(ctx, runner)
	if err != nil {
		return err
	}
	defer key.close()
	releaseTarget, err := existingReleaseTarget(ctx, repo, key, api, resolved, candidates)
	if err != nil {
		return err
	}
	for _, c := range candidates {
		action, err := inspectReleaseState(ctx, api, gitTagVerifier{repo: repo, key: key}, c, releaseTarget)
		if err != nil {
			return err
		}
		if err := appendCandidateSummary(env.summary, env, c, resolved, action); err != nil {
			return err
		}
		fmt.Printf("preflight passed for %s at %s (%s)\n", c.tag, resolved, action)
	}
	return appendOutputs(env.output, map[string]string{"resolved_sha": resolved, "lz4_tag": candidates[0].tag, "root_tag": candidates[1].tag})
}

func validateReleaseMode(mode string) error {
	switch mode {
	case "validate", "publish":
		return nil
	default:
		return fmt.Errorf("mode must be validate or publish, got %q", mode)
	}
}

func appendCandidateSummary(path string, env environment, c candidate, resolved string, action releaseAction) error {
	if path == "" {
		return nil
	}
	releaseType := "stable"
	if c.prerelease {
		releaseType = "prerelease"
	}
	latest := "no"
	if c.module == "root" && !c.prerelease {
		latest = "yes"
	}
	content := fmt.Sprintf("## Release candidate\n\n"+
		"| Field | Value |\n| --- | --- |\n"+
		"| Mode | `%s` |\n| Module | `%s` |\n| Module path | `%s` |\n"+
		"| Requested target | `%s` |\n| Resolved commit | `%s` |\n| Tag | `%s` |\n"+
		"| Release type | `%s` |\n| Becomes Latest | `%s` |\n| Recovery action | `%s` |\n\n"+
		"All later jobs use resolved commit `%s`; movement of `%s` cannot change this run.\n",
		env.mode, c.module, c.modulePath, env.target, resolved, c.tag, releaseType, latest, action, resolved, env.target)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open GITHUB_STEP_SUMMARY: %w", err)
	}
	defer f.Close()
	_, err = f.WriteString(content)
	return err
}

func gate(ctx context.Context, runner commandRunner, env environment, candidates []candidate) error {
	api, err := newGitHubAPI(env.apiURL, env.repository, env.apiToken)
	if err != nil {
		return err
	}
	if err := checkBlockers(ctx, api); err != nil {
		return err
	}
	key, err := loadTrustedKey(ctx, runner)
	if err != nil {
		return err
	}
	defer key.close()
	target, err := existingReleaseTarget(ctx, gitRepository{runner: runner}, key, api, strings.ToLower(env.target), candidates)
	if err != nil {
		return err
	}
	var actions []string
	for _, c := range candidates {
		action, err := inspectReleaseState(ctx, api, gitTagVerifier{repo: gitRepository{runner: runner}, key: key}, c, target)
		if err != nil {
			return err
		}
		actions = append(actions, c.tag+": "+string(action))
		fmt.Printf("publication gate passed for %s (%s)\n", c.tag, action)
	}
	if err := appendOutputs(env.output, map[string]string{"release_action": strings.Join(actions, "; ")}); err != nil {
		return err
	}
	return nil
}

type releasePublisher struct {
	api, blockerAPI *githubAPI
	key             *trustedKey
	env             environment
	repo            gitRepository
}

func publish(ctx context.Context, runner commandRunner, env environment, candidates []candidate) error {
	if env.repository != "scylladb/gocql" {
		return fmt.Errorf("publication requires the upstream repository")
	}
	api, err := newGitHubAPI(env.apiURL, env.repository, env.apiToken)
	if err != nil {
		return err
	}
	queryAPI, err := newGitHubAPI(env.apiURL, env.repository, env.blockerToken)
	if err != nil {
		return err
	}
	if err := checkBlockers(ctx, queryAPI); err != nil {
		return err
	}
	repo := gitRepository{runner: runner}
	source, err := resolveTarget(ctx, repo, env.target)
	if err != nil {
		return err
	}
	key, err := loadTrustedKey(ctx, runner)
	if err != nil {
		return err
	}
	defer key.close()
	target, err := existingReleaseTarget(ctx, repo, key, api, source, candidates)
	if err != nil {
		return err
	}
	for _, c := range candidates {
		if _, err := inspectReleaseState(ctx, api, gitTagVerifier{repo: repo, key: key}, c, target); err != nil {
			return err
		}
	}
	if target == source {
		target, err = createReleaseCommit(ctx, repo, key, source, env.version)
		if err != nil {
			return err
		}
	}
	env.target = target
	publisher := releasePublisher{api: api, blockerAPI: queryAPI, key: key, repo: repo, env: env}
	if err := appendOutputs(env.output, map[string]string{"signed_commit": target, "validated_source": source}); err != nil {
		return err
	}
	for _, c := range candidates {
		if err := publisher.publishCandidate(ctx, c); err != nil {
			return fmt.Errorf("publish %s: %w", c.tag, err)
		}
	}
	return nil
}

func (p releasePublisher) publishCandidate(ctx context.Context, c candidate) error {
	if err := checkBlockers(ctx, p.blockerAPI); err != nil {
		return err
	}
	api, key, repo, env := p.api, p.key, p.repo, p.env
	verifier := gitTagVerifier{repo: repo, key: key}
	action, err := inspectReleaseState(ctx, api, verifier, c, strings.ToLower(env.target))
	if err != nil {
		return err
	}
	if action == actionComplete {
		if err := api.verifyPublishedCommit(ctx, env.target, key); err != nil {
			return err
		}
		fmt.Printf("%s and its GitHub Release already exist and are valid\n", c.tag)
		return nil
	}
	if action == actionCreateBoth {
		_, err = key.signGit(ctx, "tag", "--sign", "--annotate", c.tag, env.target, "--message", c.title)
		if err != nil {
			return fmt.Errorf("create signed tag: %w", err)
		}
		if err := verifier.verifyLocalTag(ctx, c.tag); err != nil {
			return fmt.Errorf("verify newly-created tag: %w", err)
		}
		if _, err := repo.git(ctx, "push", "origin", "refs/tags/"+c.tag+":refs/tags/"+c.tag); err != nil {
			return fmt.Errorf("push tag: %w", err)
		}
	}
	if err := api.verifyPublishedCommit(ctx, env.target, key); err != nil {
		return err
	}
	previous, err := previousTag(ctx, repo, key, c, env.target)
	if err != nil {
		return err
	}
	args := []string{"release", "create", c.tag, "--repo", env.repository, "--verify-tag", "--generate-notes", "--notes-start-tag", previous, "--target", env.target, "--title", c.title}
	if c.prerelease {
		args = append(args, "--prerelease")
	}
	if c.module == "root" && !c.prerelease {
		args = append(args, "--latest")
	} else {
		args = append(args, "--latest=false")
	}
	if _, err := repo.runner.run(ctx, command{name: "gh", args: args}); err != nil {
		return fmt.Errorf("create GitHub Release: %w", err)
	}
	var finalAction releaseAction
	for attempt := 0; attempt < 5; attempt++ {
		finalAction, err = inspectReleaseState(ctx, api, verifier, c, strings.ToLower(env.target))
		if err == nil && finalAction == actionComplete {
			if err = verifyNewReleaseLatest(ctx, api, c); err == nil {
				fmt.Printf("published and verified %s from %s\n", c.tag, env.target)
				return nil
			}
		}
		if attempt != 4 {
			time.Sleep(2 * time.Second)
		}
	}
	if err != nil {
		return fmt.Errorf("verify published release: %w", err)
	}
	return fmt.Errorf("publication did not converge to complete state (got %s)", finalAction)
}

func appendOutputs(path string, values map[string]string) error {
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open GITHUB_OUTPUT: %w", err)
	}
	defer f.Close()
	for key, value := range values {
		if strings.ContainsAny(key+value, "\r\n") {
			return fmt.Errorf("refusing to write multiline workflow output %q", key)
		}
		if _, err := fmt.Fprintf(f, "%s=%s\n", key, value); err != nil {
			return err
		}
	}
	return nil
}
