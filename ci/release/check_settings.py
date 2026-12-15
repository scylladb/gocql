#!/usr/bin/env python3
"""Audit native merge-queue rules without changing repository settings."""

import json

from native_queue import api, repository


REQUIRED_QUEUE_RULES = [
    {
        "type": "merge_queue",
        "parameters": {
            "check_response_timeout_minutes": 360,
            "grouping_strategy": "ALLGREEN",
            "max_entries_to_build": 1,
            "max_entries_to_merge": 1,
            "merge_method": "REBASE",
            "min_entries_to_merge": 1,
            "min_entries_to_merge_wait_minutes": 1,
        },
    },
    {
        "type": "required_status_checks",
        "parameters": {
            "do_not_enforce_on_create": True,
            "required_status_checks": [
                {"context": "Release queue validation", "integration_id": 15368}
            ],
            "strict_required_status_checks_policy": False,
        },
    },
]


def audit(rules):
    errors = []
    queues = [rule["parameters"] for rule in rules if rule["type"] == "merge_queue"]
    if len(queues) != 1:
        errors.append("Require exactly one native merge queue for master.")
    else:
        params = queues[0]
        if any(
            params.get(key) != value
            for key, value in {
                "max_entries_to_build": 1,
                "max_entries_to_merge": 1,
                "merge_method": "REBASE",
                "grouping_strategy": "ALLGREEN",
            }.items()
        ):
            errors.append(
                "Use one build entry, one merge entry, ALLGREEN grouping and REBASE merges."
            )
        if params.get("check_response_timeout_minutes", 0) < 240:
            errors.append(
                "Allow at least 240 minutes for release validation (360 recommended)."
            )
    checks = [
        check
        for rule in rules
        if rule["type"] == "required_status_checks"
        for check in rule["parameters"]["required_status_checks"]
    ]
    if not any(
        check["context"] == "Release queue validation"
        and check.get("integration_id") == 15368
        for check in checks
    ):
        errors.append(
            "Require Release queue validation from GitHub Actions (app 15368)."
        )
    return errors


def main():
    errors = audit(api(f"repos/{repository()}/rules/branches/master"))
    if errors:
        print("\n".join(errors))
        print(
            "After the workflows land, add these rules while preserving existing protections:"
        )
        print(json.dumps(REQUIRED_QUEUE_RULES, indent=2))
        raise SystemExit(1)
    print("Native merge-queue configuration is ready.")


if __name__ == "__main__":
    main()
