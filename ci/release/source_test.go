package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type sourceTestRunner struct {
	output string
	err    error
}

func (r sourceTestRunner) run(context.Context, command) (string, error) {
	return r.output, r.err
}

func TestSourceValidationRejectsDifferentCheckoutBeforeAPI(t *testing.T) {
	t.Setenv("RELEASE_VERSION", "1.21.0")
	t.Setenv("RELEASE_TARGET_COMMIT", strings.Repeat("a", 40))
	t.Setenv("GH_TOKEN", "")
	for _, tc := range []struct {
		output, want string
		err          error
	}{
		{strings.Repeat("b", 40), "source checkout must match candidate", nil},
		{"", "resolve source checkout", errors.New("missing object")},
	} {
		err := run(context.Background(), []string{"validate-source"}, sourceTestRunner{output: tc.output, err: tc.err})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("error = %v, want %q before API authentication", err, tc.want)
		}
	}
}
