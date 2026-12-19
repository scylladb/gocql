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

# pip's HTTP retries do not cover the git subprocess used for VCS installs.
# Retry the complete install so a transient GitHub outage can recover.
for attempt in 1 2 3; do
    if pip install "$1"; then
        exit 0
    else
        status=$?
    fi
    if (( attempt < 3 )); then
        printf 'CCM installation failed (attempt %s/3); retrying in 10 seconds\n' "$attempt" >&2
        sleep 10
    fi
done
exit "$status"
