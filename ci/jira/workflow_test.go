// Copyright (C) 2026 ScyllaDB

package jira

import (
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/gocql/gocql/internal/yaml"
)

type workflow struct {
	Name string
	On   map[string]struct {
		Types     []string
		Workflows []string
		Inputs    map[string]any
	} `json:"on"`
	Permissions map[string]string
	Jobs        map[string]struct {
		Uses        string
		Needs       string
		If          string
		Permissions map[string]string
		With        map[string]string
		Secrets     map[string]string
		Steps       []struct {
			Uses string
			Run  string
			Env  map[string]string
			With map[string]any
		}
	}
}

func readWorkflow(t *testing.T, name string) workflow {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", name))
	if err != nil {
		t.Fatal(err)
	}
	var w workflow
	if err := yaml.Unmarshal(data, &w); err != nil {
		t.Fatal(err)
	}
	return w
}

func TestRecorderHasNoPrivilegedExecution(t *testing.T) {
	w := readWorkflow(t, "pr-event-record.yml")
	if len(w.On) != 1 || len(w.On["pull_request"].Types) == 0 {
		t.Fatal("recorder must run only on pull_request events")
	}
	if len(w.Permissions) != 0 || len(w.Jobs) != 1 {
		t.Fatal("recorder must have no token permissions and one recording job")
	}
	j := w.Jobs["record"]
	if j.Uses != "" || len(j.Permissions) != 0 || len(j.Secrets) != 0 || len(j.Steps) != 2 {
		t.Fatal("recorder must only record fields and upload them")
	}
	if j.Steps[0].Uses != "" || strings.Contains(j.Steps[0].Run, "${{") {
		t.Fatal("recording must pass event data through environment variables")
	}
	if !reflect.DeepEqual(j.Steps[0].Env, map[string]string{
		"PR_NUMBER": "${{ github.event.pull_request.number }}", "ACTION": "${{ github.event.action }}",
		"LABEL": "${{ github.event.label.name }}", "REVIEWER": "${{ github.event.requested_reviewer.login }}",
	}) {
		t.Fatal("recorder must receive only the four event fields")
	}
	if !strings.HasPrefix(j.Steps[1].Uses, "actions/upload-artifact@") ||
		j.Steps[1].With["name"] != "pr-event" || j.Steps[1].With["path"] != "pr-event/" {
		t.Fatal("recorder must upload the shared reader's artifact layout")
	}

	// Exercise the actual recorder script, preserving field contents as data.
	dir := t.TempDir()
	cmd := exec.Command("bash", "-e", "-c", j.Steps[0].Run)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "PR_NUMBER=1341", "ACTION=labeled",
		"LABEL=release: review needed", "REVIEWER=example-reviewer"}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("record event: %v\n%s", err, out)
	}
	for field, want := range map[string]string{
		"number": "1341\n", "action": "labeled\n", "label": "release: review needed\n",
		"requested_reviewer": "example-reviewer\n",
	} {
		data, err := os.ReadFile(filepath.Join(dir, "pr-event", field))
		if err != nil || string(data) != want {
			t.Errorf("%s = %q, %v; want %q", field, data, err, want)
		}
	}
}

func TestSyncConsumesValidatedEvents(t *testing.T) {
	recorder := readWorkflow(t, "pr-event-record.yml")
	w := readWorkflow(t, "call_jira_sync.yml")
	if _, ok := w.On["pull_request_target"]; ok {
		t.Fatal("sync must consume the recorder rather than pull_request_target")
	}
	if len(w.On) != 2 || !reflect.DeepEqual(w.On["workflow_run"].Workflows, []string{recorder.Name}) ||
		!reflect.DeepEqual(w.On["workflow_run"].Types, []string{"completed"}) {
		t.Fatal("sync must consume completed recorder runs and support manual replay")
	}
	for _, field := range []string{"pr_number", "action", "label", "requested_reviewer"} {
		if _, ok := w.On["workflow_dispatch"].Inputs[field]; !ok {
			t.Errorf("manual replay missing %s", field)
		}
	}
	if len(w.Permissions) != 0 || len(w.Jobs) != 2 {
		t.Fatal("permissions must be scoped to the reader and sync jobs")
	}
	reader, sync := w.Jobs["event"], w.Jobs["jira-sync"]
	prefix := "scylladb/github-automation/.github/workflows/"
	if !regexp.MustCompile("^" + regexp.QuoteMeta(prefix) + `read-pr-event\.yaml@[0-9a-f]{40}$`).MatchString(reader.Uses) {
		t.Fatal("reader must be pinned to the shared validator")
	}
	ref := strings.Split(reader.Uses, "@")[1]
	if sync.Uses != prefix+"main_pr_events_jira_sync.yml@"+ref || sync.Needs != "event" ||
		sync.If != "needs.event.outputs.pr_number != ''" {
		t.Fatal("sync must use the same revision and depend on a validated PR number")
	}
	if !reflect.DeepEqual(reader.Permissions, map[string]string{"actions": "read", "pull-requests": "read"}) ||
		len(reader.Secrets) != 0 || len(reader.Steps) != 0 || len(sync.Steps) != 0 {
		t.Fatal("reader must be read-only; privileged jobs must execute only shared workflows")
	}
	if !reflect.DeepEqual(sync.Permissions, map[string]string{
		"contents": "read", "pull-requests": "write", "issues": "write",
	}) || !reflect.DeepEqual(sync.Secrets, map[string]string{
		"caller_jira_auth": "${{ secrets.USER_AND_KEY_FOR_JIRA_AUTOMATION }}",
	}) {
		t.Fatal("only Jira sync may receive its token permissions and Jira credential")
	}
	for input, output := range map[string]string{
		"caller_action": "action", "pr_number": "pr_number", "label": "label", "requested_reviewer": "requested_reviewer",
	} {
		if sync.With[input] != "${{ needs.event.outputs."+output+" }}" {
			t.Errorf("%s must come from the validated event", input)
		}
	}
}
