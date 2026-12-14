#!/bin/bash

set -euxo pipefail

# shellcheck disable=SC1091
. aws-broker-app/ci/ci-utils.sh

# Dry-run wiring smoke test for apply-elasticache-service-updates' notify
# path. Does NOT prove a real major-version update gets emailed/applied
# (none exists in test); proves CF auth, SMTP config, DB migration, and AWS
# auth all connect and the task exits 0.

TASK_APP="aws-broker-tasks"

# Log into CF
login

# Run in dry-run: exercises CF auth, SMTP config, AWS auth, DB migration
# without applying updates or sending email.
cf run-task "$TASK_APP" --command "tasks -action apply-elasticache-service-updates -service elasticache -dry-run"

# Get finished task state with app guid
task_app_guid=$(cf curl "/v3/apps?names=$TASK_APP" | jq -r ".resources[0].guid")

get_task_state "$task_app_guid"
