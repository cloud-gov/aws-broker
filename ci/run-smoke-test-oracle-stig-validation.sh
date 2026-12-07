#!/bin/bash

set -euxo pipefail

# shellcheck disable=SC1091
. aws-broker-app/ci/ci-utils.sh

# Environment variables used for reference
# $CF_API_URL
# $CF_USERNAME
# $CF_PASSWORD
# $CF_ORGANIZATION
# $CF_SPACE
# $BROKER_NAME
# $SERVICE_PLAN - ie. medium-oracle-se2
# $ORACLE_STIG_VALIDATOR_IMAGE - ECR image for the STIG validator app
# $DOCKER_USER - ECR access key id for the validator image
# $CF_DOCKER_PASSWORD - ECR pull secret, read from the environment by `cf push`

WAIT_TIMEOUT=${WAIT_TIMEOUT:-7200}
SERVICE_NAME="oracle-stig-smoke-test-$SERVICE_PLAN"
VALIDATOR_APP="oracle-stig-validator-smoke-test-$SERVICE_PLAN"
SQLCL_APP="oracle-stig-sqlcl-smoke-test-$SERVICE_PLAN"

# Log in to CF
login

# Clean up existing apps and service if present
cf delete -f "$SQLCL_APP"
cf delete -f "$VALIDATOR_APP"
delete_existing_service "$SERVICE_NAME"

# 1. Deploy db
cf create-service aws-rds "$SERVICE_PLAN" "$SERVICE_NAME" -b "$BROKER_NAME"
wait_for_service_instance_success_with_timeout "$SERVICE_NAME" "$WAIT_TIMEOUT"

# 2. Deploy app (STIG validator), idle until bound
cf push "$VALIDATOR_APP" --no-start --no-route -u process -k 2GB \
  --docker-image "$ORACLE_STIG_VALIDATOR_IMAGE" --docker-username "$DOCKER_USER" \
  -c 'sleep infinity'

# 3. Bind to app
wait_for_service_bindable "$VALIDATOR_APP" "$SERVICE_NAME"
cf start "$VALIDATOR_APP"

# 4. Run platform-only controls (customer-responsibility controls skipped).
cf ssh "$VALIDATOR_APP" -c "/usr/local/bin/cf-ssh-validation.sh --skip-customer-controls-expect-no-failure"

# Run all controls. The instance has not been customer-hardened yet, so
# customer-responsibility controls are expected to fail.
cf ssh "$VALIDATOR_APP" -c "/usr/local/bin/cf-ssh-validation.sh --all-controls-expect-failures"

# 5. Deploy java app (SQLcl buildpack), idle until bound
pushd cg-oracle-stig-overlay
make vendor-sqlcl-cf stage-sqlcl-cf
cf push "$SQLCL_APP" -f runner/sqlcl-cf/manifest.yml -p runner/sqlcl-cf --no-start
popd

# 6. Bind to db
wait_for_service_bindable "$SQLCL_APP" "$SERVICE_NAME"
cf start "$SQLCL_APP"

# shellcheck disable=SC2016
cf ssh "$SQLCL_APP" -c 'bash $HOME/app/entrypoint.sh -f $HOME/app/hardening/00_connectivity_check.sql'

# 7. Apply customer hardening through the bound SQLcl app, using the overlay's
# reviewed example input (same values a customer following the docs would
# start from).
pushd cg-oracle-stig-overlay
make harden-customer-cloudgov \
  SQLCL_CF_APP="$SQLCL_APP" \
  CF_APP_INSTANCE=0 \
  HARDENING_INPUT=hardening/sql/customer-hardening-input.sql.example
popd

# 8. Run all controls again. Customer hardening has now been applied, so no
# failures are expected.
cf ssh "$VALIDATOR_APP" -c "/usr/local/bin/cf-ssh-validation.sh --all-controls-expect-no-failure"

# Clean up apps and service
cf delete -f "$SQLCL_APP"
cf delete -f "$VALIDATOR_APP"
cf delete-service -f "$SERVICE_NAME"
wait_for_deletion "$SERVICE_NAME"
