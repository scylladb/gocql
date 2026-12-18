//go:build unit

/*
 * Copyright (C) 2026 ScyllaDB
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ccm

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestCCMMakeJavaEnvironment(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Makefile uses bash")
	}
	if _, err := exec.LookPath("make"); err != nil {
		t.Skip("make is unavailable")
	}

	dir := t.TempDir()
	runnerBin := filepath.Join(dir, "runner-bin")
	javaHome := filepath.Join(dir, "jdk11")
	for _, bin := range []string{runnerBin, filepath.Join(javaHome, "bin")} {
		if err := os.MkdirAll(bin, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(bin, "java"), []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	// Stand in for the Go test process so no cluster is needed. CCM requires
	// java on PATH to match JAVA_HOME before it can restart a Cassandra node.
	probe := `#!/bin/sh
actual=$(command -v java)
if [ "$actual" != "$GOCQL_EXPECTED_JAVA" ]; then
    printf 'java on PATH: %s; expected: %s\n' "$actual" "$GOCQL_EXPECTED_JAVA" >&2
    exit 1
fi
echo 'CCM Java environment OK'
`
	if err := os.WriteFile(filepath.Join(runnerBin, "go"), []byte(probe), 0755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, home, want string }{
		{"selected_java_11", javaHome, filepath.Join(javaHome, "bin", "java")},
		{"without_runner_java_alias", "", filepath.Join(runnerBin, "java")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("JAVA_HOME_11_X64", tc.home)
			t.Setenv("PATH", runnerBin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("GOCQL_EXPECTED_JAVA", tc.want)
			cmd := exec.Command("make", "--no-print-directory", "ccm-test")
			cmd.Dir = filepath.Join("..", "..")
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("make ccm-test: %v\n%s", err, out)
			}
			if !strings.Contains(string(out), "CCM Java environment OK") {
				t.Fatalf("environment probe did not run: %s", out)
			}
		})
	}
}
