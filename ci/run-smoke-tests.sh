#!/bin/bash

set -euxo pipefail

# shellcheck disable=SC1091
. aws-broker-app/ci/ci-utils.sh

TEST_ID=$(get_test_id)
APP_NAME="smoke-tests-$SERVICE_PLAN-$TEST_ID-app"
SERVICE_NAME="rds-smoke-tests-$SERVICE_PLAN-$TEST_ID-service"
WAIT_TIMEOUT=${WAIT_TIMEOUT:-3600}

# Log in to CF
login

# Clean up existing app and service if present
cf delete -f "$APP_NAME"
delete_existing_service "$SERVICE_NAME"

# change into the directory and push the app without starting it.
pushd aws-broker-app/ci/smoke-tests/aws-rds

if echo "$SERVICE_PLAN" | grep oracle >/dev/null; then
  # Download Oracle Instant Client which is necessary
  # making connections to Oracle database from the smoke test app
  wget https://download.oracle.com/otn_software/linux/instantclient/1933000/instantclient-basiclite-linux.x64-19.33.0.0.0dbru.zip
  unzip instantclient-basiclite-linux.x64-19.33.0.0.0dbru.zip -d instantclient
  # Move downloaded instant client to predictable location
  mv instantclient/instantclient_*/* instantclient
  rm instantclient-basiclite-linux.x64-19.33.0.0.0dbru.zip
fi

cf push "$APP_NAME" -f manifest.yml --var rds-service="$SERVICE_NAME" --no-start

# set some variables that it needs
cf set-env "$APP_NAME" DB_TYPE "$DB_TYPE"
cf set-env "$APP_NAME" SERVICE_NAME "$SERVICE_NAME"

# Create service
if echo "$SERVICE_PLAN" | grep mysql >/dev/null; then
  # test out the enable_functions stuff
  cf create-service aws-rds "$SERVICE_PLAN" "$SERVICE_NAME" -b "$BROKER_NAME" -c '{"enable_functions": true}'
else
  # create a regular instance
  cf create-service aws-rds "$SERVICE_PLAN" "$SERVICE_NAME" -b "$BROKER_NAME"
fi

wait_for_service_instance_success_with_timeout "$SERVICE_NAME" "$WAIT_TIMEOUT"
wait_for_service_bindable "$APP_NAME" "$SERVICE_NAME"

# wait for the app to start. if the app starts, it's passed the smoke test.
cf push "$APP_NAME" --var rds-service="$SERVICE_NAME"

# Clean up app and service
cf delete -f "$APP_NAME"
cf delete-service -f "$SERVICE_NAME"
wait_for_deletion "$SERVICE_NAME"
