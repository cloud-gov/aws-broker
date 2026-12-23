package rds

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"code.cloudfoundry.org/brokerapi/v13/domain"
	"code.cloudfoundry.org/brokerapi/v13/domain/apiresponses"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/cloud-gov/aws-broker/asyncmessage"
	"github.com/cloud-gov/aws-broker/base"
	"github.com/cloud-gov/aws-broker/catalog"
	"github.com/cloud-gov/aws-broker/config"
	"github.com/cloud-gov/aws-broker/helpers"
	"github.com/cloud-gov/aws-broker/helpers/request"
	"github.com/cloud-gov/aws-broker/mocks"
	"github.com/go-test/deep"
	"github.com/google/uuid"

	brokertags "github.com/cloud-gov/go-broker-tags"
)

func TestValidate(t *testing.T) {
	testCases := map[string]struct {
		options     Options
		settings    *config.Settings
		dbType      string
		expectedErr bool
	}{
		"invalid binary log format": {
			options: Options{
				BinaryLogFormat: "foo",
			},
			settings:    &config.Settings{},
			expectedErr: true,
		},
		"MIXED binary log format": {
			options: Options{
				BinaryLogFormat: "MIXED",
			},
			settings:    &config.Settings{},
			expectedErr: false,
		},
		"accepted storage type": {
			options: Options{
				StorageType: "gp3",
			},
			settings:    &config.Settings{},
			expectedErr: false,
		},
		"invalid storage type": {
			options: Options{
				StorageType: "io1",
			},
			settings:    &config.Settings{},
			expectedErr: true,
		},
		"valid long_query_time": {
			options: Options{
				LongQueryTime: aws.Float64(0.5),
			},
			settings:    &config.Settings{},
			expectedErr: false,
		},
		"invalid long_query_time": {
			options: Options{
				LongQueryTime: aws.Float64(-1),
			},
			settings:    &config.Settings{},
			expectedErr: true,
		},
		"valid pg_query_logging": {
			options: Options{
				PgQueryLogging: &PgQueryLoggingOptions{
					LogStatement:            aws.String("ddl"),
					LogMinDurationStatement: aws.Int64(500),
				},
			},
			settings:    &config.Settings{},
			expectedErr: false,
		},
		"invalid pg_query_logging": {
			options: Options{
				PgQueryLogging: &PgQueryLoggingOptions{
					LogStatement:            aws.String("INVALID"),
					LogMinDurationStatement: aws.Int64(500),
				},
			},
			settings:    &config.Settings{},
			expectedErr: true,
		},
		"valid cloudwatch log group export for dbType": {
			options: Options{
				EnableCloudWatchLogGroupExports: []string{"postgresql"},
			},
			settings:    &config.Settings{},
			dbType:      "postgres",
			expectedErr: false,
		},
		"invalid cloudwatch log group export for dbType": {
			options: Options{
				EnableCloudWatchLogGroupExports: []string{"not-a-real-log-type"},
			},
			settings:    &config.Settings{},
			dbType:      "postgres",
			expectedErr: true,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			err := test.options.Validate(test.settings, test.dbType)
			if test.expectedErr && err == nil {
				t.Fatalf("expected error")
			}
			if !test.expectedErr && err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
		})
	}
}

func TestParseModifyOptionsFromRequest(t *testing.T) {
	testCases := map[string]struct {
		broker          *rdsBroker
		updateDetails   domain.UpdateDetails
		expectedOptions Options
		expectErr       bool
	}{
		"enable PG cron not specified": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(``),
			},
			expectedOptions: Options{
				AllocatedStorage:   0,
				EnableFunctions:    false,
				PubliclyAccessible: false,
				Version:            "",
				BinaryLogFormat:    "",
			},
		},
		"enable PG cron true": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{ "enable_pg_cron": true }`),
			},
			expectedOptions: Options{
				AllocatedStorage:   0,
				EnablePgCron:       aws.Bool(true),
				EnableFunctions:    false,
				PubliclyAccessible: false,
				Version:            "",
				BinaryLogFormat:    "",
			},
		},
		"enable PG cron false": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{ "enable_pg_cron": false }`),
			},
			expectedOptions: Options{
				AllocatedStorage:   0,
				EnablePgCron:       aws.Bool(false),
				EnableFunctions:    false,
				PubliclyAccessible: false,
				Version:            "",
				BinaryLogFormat:    "",
			},
		},
		"rotate creds true": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{ "rotate_credentials": true }`),
			},
			expectedOptions: Options{
				AllocatedStorage:   0,
				RotateCredentials:  aws.Bool(true),
				EnableFunctions:    false,
				PubliclyAccessible: false,
				Version:            "",
				BinaryLogFormat:    "",
			},
		},
		"rotate creds false": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{ "rotate_credentials": false }`),
			},
			expectedOptions: Options{
				AllocatedStorage:   0,
				RotateCredentials:  aws.Bool(false),
				EnableFunctions:    false,
				PubliclyAccessible: false,
				Version:            "",
				BinaryLogFormat:    "",
			},
		},
		"rotate creds not specified": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{}`),
			},
			expectedOptions: Options{
				AllocatedStorage:   0,
				EnableFunctions:    false,
				PubliclyAccessible: false,
				Version:            "",
				BinaryLogFormat:    "",
			},
		},
		"backup retention period less than minimum is rejected": {
			broker: &rdsBroker{
				settings: &config.Settings{
					MinBackupRetention: 14,
				},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{"backup_retention_period": 0}`),
			},
			expectedOptions: Options{
				AllocatedStorage:      0,
				EnableFunctions:       false,
				PubliclyAccessible:    false,
				Version:               "",
				BinaryLogFormat:       "",
				BackupRetentionPeriod: aws.Int64(0),
			},
			expectErr: true,
		},
		"allocated storage exceeding maxmimum is rejected": {
			broker: &rdsBroker{
				settings: &config.Settings{
					MaxAllocatedStorage: 100,
				},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{"storage": 150}`),
			},
			expectedOptions: Options{
				AllocatedStorage:   150,
				EnableFunctions:    false,
				PubliclyAccessible: false,
				Version:            "",
				BinaryLogFormat:    "",
			},
			expectErr: true,
		},
		"throws error on invalid JSON": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{"foo": }`),
			},
			expectedOptions: Options{
				AllocatedStorage:   0,
				EnableFunctions:    false,
				PubliclyAccessible: false,
				Version:            "",
				BinaryLogFormat:    "",
			},
			expectErr: true,
		},
		"long_query_time specified": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{"long_query_time": 0.5 }`),
			},
			expectedOptions: Options{
				LongQueryTime: aws.Float64(0.5),
			},
		},
		"invalid long_query_time rejected": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{"long_query_time": -1 }`),
			},
			expectedOptions: Options{
				LongQueryTime: aws.Float64(-1),
			},
			expectErr: true,
		},
		"pg_query_logging specified ": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{"pg_query_logging": {"log_statement": "ddl", "log_min_duration_statement": 500}}`),
			},
			expectedOptions: Options{
				PgQueryLogging: &PgQueryLoggingOptions{
					LogStatement:            aws.String("ddl"),
					LogMinDurationStatement: aws.Int64(500),
				},
			},
		},
		"invalid pg_query_logging rejected ": {
			broker: &rdsBroker{
				settings: &config.Settings{},
			},
			updateDetails: domain.UpdateDetails{
				RawParameters: []byte(`{"pg_query_logging": {"log_statement": "INVALID"}}`),
			},
			expectedOptions: Options{
				PgQueryLogging: &PgQueryLoggingOptions{
					LogStatement: aws.String("INVALID"),
				},
			},
			expectErr: true,
		},
	}
	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			options, err := test.broker.parseModifyOptionsFromRequest(test.updateDetails, "")
			if !test.expectErr && err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			if test.expectErr && err == nil {
				t.Errorf("expected error, got nil")
			}
			if !reflect.DeepEqual(test.expectedOptions, options) {
				t.Errorf("expected: %+v, got %+v", test.expectedOptions, options)
			}
		})
	}
}

func TestCreateInstanceSuccess(t *testing.T) {
	testCases := map[string]struct {
		planID           string
		dbInstance       *RDSInstance
		tagManager       brokertags.TagManager
		settings         *config.Settings
		catalog          *catalog.Catalog
		provisionDetails domain.ProvisionDetails
	}{
		"success": {
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID: "123",
							},
						},
					},
				},
			},
			planID: "123",
			dbInstance: &RDSInstance{
				Instance: base.Instance{
					Uuid: helpers.RandStr(10),
				},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
				Environment:   "test", // use the mock adapter
			},
			provisionDetails: domain.ProvisionDetails{
				PlanID: "123",
			},
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			brokerDB, err := testDBInit()
			if err != nil {
				t.Fatal(err)
			}

			broker := &rdsBroker{
				brokerDB:   brokerDB,
				catalog:    test.catalog,
				settings:   test.settings,
				tagManager: test.tagManager,
				dbAdapter:  &mockDBAdapter{},
			}

			err = broker.CreateInstance(test.dbInstance.Uuid, test.provisionDetails)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestModify(t *testing.T) {
	brokerDB, err := testDBInit()
	if err != nil {
		t.Fatal(err)
	}

	reconcileDbStateRDSInstanceUUID := uuid.NewString()
	reconcileUpdateDbVersionRDSInstanceUUID := uuid.NewString()

	testCases := map[string]struct {
		dbInstance           *RDSInstance
		expectedResponseCode int
		tagManager           brokertags.TagManager
		settings             *config.Settings
		catalog              *catalog.Catalog
		modifyRequest        request.Request
		updateDetails        domain.UpdateDetails
		expectedDbInstance   *RDSInstance
		dbAdapter            dbAdapter
		expectErr            bool
	}{
		"success": {
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID:            "123",
								PlanUpdatable: aws.Bool(true),
							},
						},
						{
							ServicePlan: domain.ServicePlan{
								ID: "456",
							},
						},
					},
				},
			},
			dbInstance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: uuid.NewString(),
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "456",
					},
				},
			}),
			expectedDbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "123",
					},
					State: base.InstanceInProgress,
				},
				Tags: map[string]string{},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
				Environment:   "test", // use the mock adapter
			},
			updateDetails: domain.UpdateDetails{
				PlanID: "123",
			},
			dbAdapter: &mockDBAdapter{
				db: brokerDB,
			},
		},
		"success with version update": {
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID:            "123",
								PlanUpdatable: aws.Bool(true),
							},
							DbType: "mysql",
						},
					},
				},
			},
			dbInstance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: uuid.NewString(),
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "123",
					},
				},
				DbType:    "mysql",
				DbVersion: "8.0",
			}),
			expectedDbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "123",
					},
					State: base.InstanceInProgress,
				},
				DbType:    "mysql",
				DbVersion: "9.0",
				Tags:      map[string]string{},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
				Environment:   "test", // use the mock adapter
			},
			updateDetails: domain.UpdateDetails{
				PlanID:        "123",
				RawParameters: json.RawMessage(`{"version": "9.0"}`),
			},
			dbAdapter: &mockDBAdapter{
				db: brokerDB,
			},
		},
		"success with replica": {
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID:            "123",
								PlanUpdatable: aws.Bool(true),
							},
							Redundant:   true,
							ReadReplica: true,
						},
						{
							ServicePlan: domain.ServicePlan{
								ID: "456",
							},
						},
					},
				},
			},
			dbInstance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: uuid.NewString(),
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "456",
					},
				},
			}),
			expectedDbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "123",
					},
					State: base.InstanceInProgress,
				},
				ReplicaDatabase: "-replica",
				Tags:            map[string]string{},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
				Environment:   "test", // use the mock adapter
			},
			updateDetails: domain.UpdateDetails{
				PlanID: "123",
			},
			dbAdapter: &mockDBAdapter{
				db: brokerDB,
			},
		},
		"reconciled db version": {
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID:            "123",
								PlanUpdatable: aws.Bool(true),
							},
							Redundant:   true,
							ReadReplica: true,
						},
						{
							ServicePlan: domain.ServicePlan{
								ID: "456",
							},
						},
					},
				},
			},
			dbInstance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: reconcileDbStateRDSInstanceUUID,
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "456",
					},
				},
				DbVersion: "15",
			}),
			expectedDbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "123",
					},
					State: base.InstanceInProgress,
				},
				DbVersion: "15.14",
				Tags:      map[string]string{},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
			},
			updateDetails: domain.UpdateDetails{
				PlanID: "123",
			},
			dbAdapter: &mockDBAdapter{
				db: brokerDB,
				reconciledInstance: &RDSInstance{
					Instance: base.Instance{
						Uuid: reconcileDbStateRDSInstanceUUID,
						Request: request.Request{
							ServiceID: "service-1",
							PlanID:    "456",
						},
					},
					DbVersion: "15.14",
				},
			},
		},
		"reconcile db version and update version": {
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID:            "123",
								PlanUpdatable: aws.Bool(true),
							},
							DbType: "postgres",
						},
						{
							ServicePlan: domain.ServicePlan{
								ID: "456",
							},
						},
					},
				},
			},
			dbInstance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: reconcileUpdateDbVersionRDSInstanceUUID,
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "456",
					},
				},
				DbVersion: "15",
				DbType:    "postgres",
			}),
			expectedDbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "123",
					},
					State: base.InstanceInProgress,
				},
				DbVersion: "15.16",
				DbType:    "postgres",
				Tags:      map[string]string{},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
			},
			updateDetails: domain.UpdateDetails{
				PlanID:        "123",
				RawParameters: json.RawMessage(`{"version": "15.16"}`),
			},
			dbAdapter: &mockDBAdapter{
				db: brokerDB,
				reconciledInstance: &RDSInstance{
					Instance: base.Instance{
						Uuid: reconcileUpdateDbVersionRDSInstanceUUID,
						Request: request.Request{
							ServiceID: "service-1",
							PlanID:    "456",
						},
					},
					DbVersion: "15.14",
					DbType:    "postgres",
				},
			},
		},
		"changing database type": {
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID:            "123",
								PlanUpdatable: aws.Bool(true),
							},
							DbType: "mysql",
						},
						{
							ServicePlan: domain.ServicePlan{
								ID: "456",
							},
						},
					},
				},
			},
			dbInstance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: uuid.NewString(),
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "456",
					},
				},
				DbVersion: "15",
				DbType:    "postgres",
			}),
			expectedDbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "456",
					},
				},
				DbVersion: "15",
				DbType:    "postgres",
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
			},
			updateDetails: domain.UpdateDetails{
				PlanID: "123",
			},
			dbAdapter: &mockDBAdapter{
				db: brokerDB,
			},
			expectErr:            true,
			expectedResponseCode: http.StatusBadRequest,
		},
		"changing to non-updateable plan": {
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID:            "123",
								PlanUpdatable: aws.Bool(false),
							},
							DbType: "postgres",
						},
						{
							ServicePlan: domain.ServicePlan{
								ID: "456",
							},
						},
					},
				},
			},
			dbInstance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: uuid.NewString(),
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "456",
					},
				},
				DbVersion: "15",
				DbType:    "postgres",
			}),
			expectedDbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "456",
					},
				},
				DbVersion: "15",
				DbType:    "postgres",
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
			},
			updateDetails: domain.UpdateDetails{
				PlanID: "123",
			},
			dbAdapter: &mockDBAdapter{
				db: brokerDB,
			},
			expectErr:            true,
			expectedResponseCode: http.StatusUnprocessableEntity,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			broker := &rdsBroker{
				brokerDB:   brokerDB,
				catalog:    test.catalog,
				settings:   test.settings,
				tagManager: test.tagManager,
				dbAdapter:  test.dbAdapter,
			}

			err = brokerDB.Create(test.dbInstance).Error
			if err != nil {
				t.Fatal(err)
			}

			err = broker.ModifyInstance(test.dbInstance.Uuid, test.updateDetails)
			if err != nil {
				if !test.expectErr {
					t.Fatal(err)
				}
				if responseErr, ok := err.(*apiresponses.FailureResponse); ok {
					if responseErr.ValidatedStatusCode(nil) != test.expectedResponseCode {
						t.Fatalf("expected error code: %d, got: %d", test.expectedResponseCode, responseErr.ValidatedStatusCode(nil))
					}
				}
			}
			if err == nil && test.expectErr {
				t.Fatal("expected error, received nil")
			}

			updatedInstance := &RDSInstance{}
			err = broker.brokerDB.First(updatedInstance, "uuid = ?", test.dbInstance.Uuid).Error
			if err != nil {
				t.Fatal(err)
			}

			test.expectedDbInstance.Uuid = test.dbInstance.Uuid
			if diff := deep.Equal(updatedInstance, test.expectedDbInstance); diff != nil {
				t.Error(diff)
			}
		})
	}
}

func TestLastOperation(t *testing.T) {
	testCases := map[string]struct {
		planID        string
		dbInstance    *RDSInstance
		expectedState base.InstanceState
		tagManager    brokertags.TagManager
		settings      *config.Settings
		catalog       *catalog.Catalog
		asyncJobMsg   *asyncmessage.AsyncJobMsg
		pollDetails   domain.PollDetails
	}{
		"create": {
			pollDetails: domain.PollDetails{
				OperationData: base.CreateOp.String(),
			},
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID: "123",
							},
						},
					},
				},
			},
			planID: "123",
			dbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: helpers.RandStr(10),
					},
					Uuid: helpers.RandStr(10),
				},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
				Environment:   "test", // use the mock adapter
			},
			asyncJobMsg: &asyncmessage.AsyncJobMsg{
				JobType: base.CreateOp,
				JobState: asyncmessage.AsyncJobState{
					Message: "completed",
					State:   base.InstanceReady,
				},
			},
			expectedState: base.InstanceReady,
		},
		"modify": {
			pollDetails: domain.PollDetails{
				OperationData: base.ModifyOp.String(),
			},
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID: "123",
							},
						},
					},
				},
			},
			planID: "123",
			dbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: helpers.RandStr(10),
					},
					Uuid: helpers.RandStr(10),
				},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
				Environment:   "test", // use the mock adapter
			},
			asyncJobMsg: &asyncmessage.AsyncJobMsg{
				JobType: base.ModifyOp,
				JobState: asyncmessage.AsyncJobState{
					Message: "completed",
					State:   base.InstanceReady,
				},
			},
			expectedState: base.InstanceReady,
		},
		"delete": {
			pollDetails: domain.PollDetails{
				OperationData: base.DeleteOp.String(),
			},
			catalog: &catalog.Catalog{
				RdsService: catalog.RDSService{
					RDSPlans: []catalog.RDSPlan{
						{
							ServicePlan: domain.ServicePlan{
								ID: "123",
							},
						},
					},
				},
			},
			planID: "123",
			dbInstance: &RDSInstance{
				Instance: base.Instance{
					Request: request.Request{
						ServiceID: helpers.RandStr(10),
					},
					Uuid: helpers.RandStr(10),
				},
			},
			tagManager: &mocks.MockTagGenerator{},
			settings: &config.Settings{
				EncryptionKey: helpers.RandStr(32),
				Environment:   "test", // use the mock adapter
			},
			expectedState: base.InstanceGone,
			asyncJobMsg: &asyncmessage.AsyncJobMsg{
				JobType: base.DeleteOp,
				JobState: asyncmessage.AsyncJobState{
					Message: "completed",
					State:   base.InstanceReady,
				},
			},
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			brokerDB, err := testDBInit()
			if err != nil {
				t.Fatal(err)
			}

			broker := &rdsBroker{
				brokerDB:   brokerDB,
				catalog:    test.catalog,
				settings:   test.settings,
				tagManager: test.tagManager,
				dbAdapter:  &mockDBAdapter{},
			}

			err = brokerDB.Create(test.dbInstance).Error
			if err != nil {
				t.Fatal(err)
			}

			if test.asyncJobMsg != nil {
				test.asyncJobMsg.BrokerId = test.dbInstance.ServiceID
				test.asyncJobMsg.InstanceId = test.dbInstance.Uuid

				err = brokerDB.Create(test.asyncJobMsg).Error
				if err != nil {
					t.Fatal(err)
				}
			}

			lastOperation, err := broker.LastOperation(test.dbInstance.Uuid, test.pollDetails)

			if err != nil {
				t.Fatal(err)
			}

			if lastOperation.State != test.expectedState.ToLastOperationState() {
				t.Errorf("expected: %s, got: %s", test.expectedState, lastOperation.State)
			}
		})
	}
}

func TestRDSGetInstance(t *testing.T) {
	brokerDB, err := testDBInit()
	if err != nil {
		t.Fatal(err)
	}

	trueVal := true
	longQueryTime := 2.5
	enablePgCron := true

	testCases := map[string]struct {
		instance *RDSInstance
		expected RDSInstanceParameters
	}{
		"postgres instance with pg-specific settings set": {
			instance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: helpers.RandStr(10),
					Request: request.Request{
						ServiceID: "service-1",
						PlanID:    "plan-1",
					},
				},
				DbType:                           "postgres",
				DbVersion:                        "16",
				AllocatedStorage:                 50,
				StorageType:                      "gp3",
				BackupRetentionPeriod:            7,
				EnabledCloudwatchLogGroupExports: []string{"postgresql", "upgrade"},
				EnablePgCron:                     &enablePgCron,
				PgQueryLogging: &PgQueryLoggingOptions{
					LogConnections: aws.String("on"),
				},
				// MySQL-only fields set anyway, to prove they're excluded
				// from a postgres instance's output.
				BinaryLogFormat: "ROW",
				LongQueryTime:   &longQueryTime,
			}),
			expected: RDSInstanceParameters{
				CurrentDbType:                    "postgres",
				CurrentVersion:                   "16",
				Storage:                          50,
				StorageType:                      "gp3",
				BackupRetentionPeriod:            7,
				EnabledCloudWatchLogGroupExports: []string{"postgresql", "upgrade"},
				EnablePgCron:                     &enablePgCron,
				PgQueryLogging: &PgQueryLoggingOptions{
					LogConnections: aws.String("on"),
				},
			},
		},
		"mysql instance with mysql-specific settings set": {
			instance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: helpers.RandStr(10),
					Request: request.Request{
						ServiceID: "service-2",
						PlanID:    "plan-2",
					},
				},
				DbType:                "mysql",
				DbVersion:             "8.0",
				AllocatedStorage:      20,
				StorageType:           "gp2",
				BackupRetentionPeriod: 3,
				EnableFunctions:       true,
				BinaryLogFormat:       "ROW",
				LongQueryTime:         &longQueryTime,
				// Postgres-only fields set anyway, to prove they're
				// excluded from a mysql instance's output.
				EnablePgCron: &enablePgCron,
				PgQueryLogging: &PgQueryLoggingOptions{
					LogConnections: aws.String("on"),
				},
			}),
			expected: RDSInstanceParameters{
				CurrentDbType:         "mysql",
				CurrentVersion:        "8.0",
				Storage:               20,
				StorageType:           "gp2",
				BackupRetentionPeriod: 3,
				EnableFunctions:       &trueVal,
				BinaryLogFormat:       "ROW",
				LongQueryTime:         &longQueryTime,
			},
		},
		"oracle-se2 instance omits both mysql- and postgres-only fields": {
			instance: createTestRdsInstance(&RDSInstance{
				Instance: base.Instance{
					Uuid: helpers.RandStr(10),
					Request: request.Request{
						ServiceID: "service-3",
						PlanID:    "plan-3",
					},
				},
				DbType:           "oracle-se2",
				DbVersion:        "19",
				AllocatedStorage: 100,
				StorageType:      "gp3",
			}),
			expected: RDSInstanceParameters{
				CurrentDbType:  "oracle-se2",
				CurrentVersion: "19",
				Storage:        100,
				StorageType:    "gp3",
			},
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			if err := brokerDB.Create(test.instance).Error; err != nil {
				t.Fatal(err)
			}

			broker := &rdsBroker{brokerDB: brokerDB}
			spec, err := broker.GetInstance(test.instance.Uuid, domain.FetchInstanceDetails{})
			if err != nil {
				t.Fatal(err)
			}

			if spec.ServiceID != test.instance.ServiceID || spec.PlanID != test.instance.PlanID {
				t.Errorf("unexpected service/plan ID: %+v", spec)
			}

			params, ok := spec.Parameters.(RDSInstanceParameters)
			if !ok {
				t.Fatalf("expected spec.Parameters to be RDSInstanceParameters, got %T", spec.Parameters)
			}

			if diff := deep.Equal(params, test.expected); diff != nil {
				t.Error(diff)
			}
		})
	}
}
