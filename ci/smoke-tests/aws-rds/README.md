# aws-rds smoke tests

Quick and dirty Go program used in database broker smoke tests.

## Usage

1. `cf create-service <service> <oracle-plan-name> <oracle-instance-name>`
1. `cf create-service <service> <posgres-plan-name> <posgres-instance-name>`
1. wait for service creation to finish
1. `cf push --var oracle-service=<oracle-instance-name> --var pg-service=<postgres-instance-name>`
1. If the app starts successfully, your brokered database service was able to be written to.
