package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/gocql/gocql/internal/yaml"
)

type releaseWorkflow struct {
	Name        string
	On          map[string]any `json:"on"`
	Permissions map[string]string
	Concurrency struct {
		Cancel bool `json:"cancel-in-progress"`
		Queue  string
	}
	Jobs map[string]struct {
		Name, Uses, If string
		Needs          any
		Environment    any
		With           map[string]any
		Permissions    map[string]string
		Steps          []struct {
			Name, Uses, Run string
			With            map[string]any
			Env             map[string]string
		}
	}
}

func releaseWorkflowFile(t *testing.T, name string) releaseWorkflow {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", name))
	if err != nil {
		t.Fatal(err)
	}
	var w releaseWorkflow
	if err := yaml.Unmarshal(data, &w); err != nil {
		t.Fatal(err)
	}
	return w
}

func TestReleaseValidationCannotUsePublicationCredentials(t *testing.T) {
	for _, name := range []string{"release-pr.yml", "release-checks.yml", "release.yml"} {
		w := releaseWorkflowFile(t, name)
		permissions := []map[string]string{w.Permissions}
		for id, job := range w.Jobs {
			permissions = append(permissions, job.Permissions)
			if job.Environment != nil {
				t.Errorf("%s/%s enters an environment during validation", name, id)
			}
			for _, step := range job.Steps {
				for _, value := range step.Env {
					if strings.Contains(value, "secrets.") {
						t.Errorf("%s/%s receives a secret during validation", name, id)
					}
				}
				if strings.Contains(step.Run, "release-helper publish") {
					t.Errorf("%s/%s can publish during validation", name, id)
				}
			}
		}
		for _, scope := range permissions {
			for permission, access := range scope {
				if access == "write" {
					t.Errorf("%s grants %s: write during validation", name, permission)
				}
			}
		}
	}
}

func TestReleasePublicationUsesMergedPRValidation(t *testing.T) {
	w := releaseWorkflowFile(t, "release-publish.yml")
	if len(w.On) != 2 || w.On["pull_request_target"] == nil || w.On["workflow_dispatch"] == nil {
		t.Fatal("publication must start after merging a release PR or explicit recovery")
	}
	trigger := w.On["pull_request_target"].(map[string]any)
	if !reflect.DeepEqual(trigger["branches"], []any{"master"}) ||
		!reflect.DeepEqual(trigger["types"], []any{"closed"}) {
		t.Fatal("publication must subscribe only to closed PRs against master")
	}
	if !strings.Contains(w.Jobs["handoff"].If, "github.event.pull_request.merged == true") ||
		!strings.Contains(w.Jobs["handoff"].If, "github.ref == 'refs/heads/master'") ||
		!strings.Contains(w.Jobs["handoff"].If, "github.repository == 'scylladb/gocql'") {
		t.Fatal("publication must filter merged upstream PRs and require trusted master")
	}
	if w.Concurrency.Cancel || w.Concurrency.Queue != "max" {
		t.Fatal("publication must retain pending runs and never cancel a partial release")
	}
	publish := w.Jobs["publish"]
	if publish.Needs != "handoff" || publish.If != "needs.handoff.outputs.release == 'true'" || publish.Environment != "release" {
		t.Fatal("signing must wait for a release-specific verified landing")
	}
	seenVerify, seenBuild := false, false
	for _, step := range publish.Steps {
		if strings.Contains(step.Run, "go build -trimpath") {
			seenBuild = true
		}
		if strings.Contains(step.Run, "merged_pr.py publish-input") {
			seenVerify = true
		}
		if step.Env["GPG_PRIVATE_KEY"] != "" && (!seenVerify || !seenBuild || step.Run != `"$RUNNER_TEMP/release-helper" publish`) {
			t.Fatal("signing credentials must only reach the trusted controller after input verification")
		}
		if strings.HasPrefix(step.Uses, "actions/checkout@") && step.With["ref"] != "${{ github.sha }}" {
			t.Fatal("publisher must check out the trusted workflow revision")
		}
	}
	if !seenVerify || !seenBuild {
		t.Fatal("publisher must build trusted code and reverify retained input on retries")
	}
}

func TestQueueGateCoversOrdinaryAndReleaseCandidates(t *testing.T) {
	w := releaseWorkflowFile(t, "release-queue.yml")
	if len(w.On) != 1 || w.On["merge_group"] == nil {
		t.Fatal("the queue must validate native merge groups")
	}
	gate := w.Jobs["gate"]
	if gate.Name != "Release queue validation" || gate.If != "always()" ||
		!reflect.DeepEqual(gate.Needs, []any{"candidate", "lint", "build", "integration", "coverage", "release-checks", "release-notes"}) {
		t.Fatal("the stable required gate must wait for the complete queue result, including failures")
	}
	if releaseWorkflowFile(t, "pr.yml").Jobs["gate"].Name != gate.Name {
		t.Fatal("PR checks must report the same required status before queue entry")
	}
	for _, step := range gate.Steps {
		if strings.HasPrefix(step.Uses, "actions/upload-artifact@") && step.With["name"] == "release-validated" {
			return
		}
	}
	t.Fatal("successful queue validation must retain its producer-bound result")
}

func TestReleaseChecksUseTheExactSourceOnBothArchitectures(t *testing.T) {
	w := releaseWorkflowFile(t, "release-checks.yml")
	if w.Jobs["build"].With["full-tests"] != true || w.Jobs["build"].With["arch"] != "amd64,arm64" ||
		w.Jobs["integration"].With["arch"] != "amd64,arm64" {
		t.Fatal("release PRs and queue candidates must run root tests and integration on both architectures")
	}
	for _, id := range []string{"lint", "build", "integration"} {
		if w.Jobs[id].With["target_commit"] != "${{ inputs.target }}" {
			t.Fatalf("%s does not use the exact candidate", id)
		}
	}
	if w.Jobs["driver-matrix"].With["driver_ref"] != "${{ inputs.target }}" ||
		w.Jobs["docs-precheck"].With["target"] != "${{ inputs.target }}" {
		t.Fatal("compatibility tests and documentation must use the exact candidate")
	}
}

func TestQueueGateRejectsFailedAndSkippedRequiredJobs(t *testing.T) {
	script := releaseWorkflowFile(t, "release-queue.yml").Jobs["gate"].Steps[0].Run
	runGate := func(values map[string]string) error {
		cmd := exec.Command("bash", "-e", "-c", script)
		cmd.Env = os.Environ()
		for key, value := range values {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
		return cmd.Run()
	}
	for _, release := range []bool{false, true} {
		values := map[string]string{"CANDIDATE": "success", "COVERAGE": "success", "RELEASE_NOTES": "success",
			"RELEASE": "false", "LINT": "success", "BUILD": "success", "INTEGRATION": "success", "RELEASE_CHECKS": "skipped"}
		required := []string{"CANDIDATE", "COVERAGE", "RELEASE_NOTES", "LINT", "BUILD", "INTEGRATION"}
		if release {
			values["RELEASE"], values["RELEASE_CHECKS"] = "true", "success"
			values["LINT"], values["BUILD"], values["INTEGRATION"] = "skipped", "skipped", "skipped"
			required = []string{"CANDIDATE", "COVERAGE", "RELEASE_NOTES", "RELEASE_CHECKS"}
		}
		if err := runGate(values); err != nil {
			t.Fatalf("valid release=%t gate failed: %v", release, err)
		}
		for _, key := range required {
			for _, state := range []string{"failure", "cancelled", "skipped", ""} {
				values[key] = state
				if runGate(values) == nil {
					t.Errorf("release=%t accepted %s=%q", release, key, state)
				}
			}
			values[key] = "success"
		}
	}
}
