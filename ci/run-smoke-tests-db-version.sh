#!/bin/bash

set -euxo pipefail

# shellcheck disable=SC1091
. aws-broker-app/ci/ci-utils.sh

# Log in to CF
login

TEST_ID=$(get_test_id)
APP_NAME="smoke-tests-db-version-$SERVICE_PLAN-$TEST_ID"
SERVICE_NAME="rds-smoke-tests-db-version-$SERVICE_PLAN-$TEST_ID"
WAIT_TIMEOUT=${WAIT_TIMEOUT:-3600}

# Clean up existing app and service if present
cf delete -f "smoke-tests-db-version-$SERVICE_PLAN"
delete_existing_service "$SERVICE_NAME"

# change into the directory and push the app without starting it.
pushd aws-broker-app/ci/smoke-tests/aws-rds
push_rds_smoke_test_app "$APP_NAME" "$SERVICE_NAME" "$DB_TYPE" --no-start

# set some variables that it needs
cf set-env "$APP_NAME" DB_TYPE "$DB_TYPE"
cf set-env "$APP_NAME" SERVICE_NAME "$SERVICE_NAME"

# Create service
cf create-service aws-rds "$SERVICE_PLAN" "$SERVICE_NAME" -b "$BROKER_NAME" -c '{"version": "'"$DB_VERSION"'"}'

wait_for_service_instance_success_with_timeout "$SERVICE_NAME" "$WAIT_TIMEOUT"
wait_for_service_bindable "$APP_NAME" "$SERVICE_NAME"

# wait for the app to start. if the app starts, it's passed the smoke test.
push_rds_smoke_test_app "$APP_NAME" "$SERVICE_NAME" "$DB_TYPE"

# Clean up app and service
cf delete -f "smoke-tests-db-version-$SERVICE_PLAN"
cf delete-service -f "$SERVICE_NAME"
wait_for_deletion "$SERVICE_NAME"
