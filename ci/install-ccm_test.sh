#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
test_dir=$(mktemp -d)
readonly repo_root test_dir
trap 'rm -rf "${test_dir}"' EXIT

cat >"${test_dir}/pip" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"${INSTALL_LOG}"
attempt=$(wc -l <"${INSTALL_LOG}")
if (( attempt <= FAIL_ATTEMPTS )); then
    exit 23
fi
EOF
cat >"${test_dir}/sleep" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${SLEEP_LOG}"
EOF
chmod +x "${test_dir}/pip" "${test_dir}/sleep"
export PATH="${test_dir}:${PATH}"
export INSTALL_LOG="${test_dir}/installs"
export SLEEP_LOG="${test_dir}/sleeps"

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

# Exercise both Make targets, including their installation markers. No network
# calls or real pip installations occur, and retry delays are mocked out.
for database in scylla cassandra; do
    for failures in 0 2 3; do
        : >"${INSTALL_LOG}"
        : >"${SLEEP_LOG}"
        config_dir="${test_dir}/${database}-${failures}"
        mkdir "${config_dir}"
        if FAIL_ATTEMPTS=$failures make --no-print-directory -C "${repo_root}" \
            "install-${database}-ccm" "CCM_CONFIG_DIR=${config_dir}" \
            CCM_SCYLLA_REPO=example.invalid/scylla CCM_SCYLLA_VERSION=test-scylla \
            CCM_CASSANDRA_REPO=example.invalid/cassandra CCM_CASSANDRA_VERSION=test-cassandra \
            >"${test_dir}/output" 2>&1; then
            (( failures < 3 )) || fail "${database}: persistent failure was accepted"
            [[ $(<"${config_dir}/ccm-type") == "${database^^}" ]] || fail "wrong CCM type"
            [[ $(<"${config_dir}/ccm-version") == "test-${database}" ]] || fail "wrong CCM version"
        else
            (( failures == 3 )) || { cat "${test_dir}/output"; fail "${database}: transient failure did not recover"; }
            [[ ! -e ${config_dir}/ccm-type && ! -e ${config_dir}/ccm-version ]] || fail "failed install wrote markers"
        fi
        attempts=$(( failures < 3 ? failures + 1 : 3 ))
        [[ $(wc -l <"${INSTALL_LOG}") -eq $attempts ]] || fail "wrong attempt count"
        [[ $(wc -l <"${SLEEP_LOG}") -eq $((attempts - 1)) ]] || fail "wrong retry delay count"
        while IFS= read -r invocation; do
            [[ $invocation == "install git+https://example.invalid/${database}.git@test-${database}" ]] || fail "wrong pip arguments"
        done <"${INSTALL_LOG}"
        while IFS= read -r delay; do
            [[ $delay == 10 ]] || fail "wrong retry delay"
        done <"${SLEEP_LOG}"
    done
done

# Keep the final pip failure code for callers; make itself translates it to 2.
: >"${INSTALL_LOG}"
: >"${SLEEP_LOG}"
status=0
FAIL_ATTEMPTS=3 bash "${repo_root}/ci/install-ccm.sh" git+https://example.invalid/ccm.git@test \
    >"${test_dir}/output" 2>&1 || status=$?
[[ $status == 23 ]] || fail "lost final pip exit status"
printf 'CCM installation retry tests passed\n'
