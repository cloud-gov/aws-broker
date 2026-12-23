package elasticsearch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"strings"

	"code.cloudfoundry.org/brokerapi/v13/domain"
	"code.cloudfoundry.org/brokerapi/v13/domain/apiresponses"

	"gorm.io/gorm"

	"github.com/cloud-gov/aws-broker/asyncmessage"
	"github.com/cloud-gov/aws-broker/base"
	"github.com/cloud-gov/aws-broker/catalog"
	"github.com/cloud-gov/aws-broker/config"
	"github.com/riverqueue/river"

	brokertags "github.com/cloud-gov/go-broker-tags"
)

type ElasticsearchAdvancedOptions struct {
	IndicesFieldDataCacheSize      string `json:"indices.fielddata.cache.size,omitempty"`
	IndicesQueryBoolMaxClauseCount string `json:"indices.query.bool.max_clause_count,omitempty"`
}

type ElasticsearchLogOptions struct {
	AuditLogs      *bool `json:"audit_logs,omitempty"`
	ErrorLogs      *bool `json:"error_logs,omitempty"`
	SearchSlowLogs *bool `json:"search_slow_logs,omitempty"`
	IndexSlowLogs  *bool `json:"index_slow_logs,omitempty"`
}

type ElasticsearchOptions struct {
	ElasticsearchVersion string                       `json:"elasticsearchVersion"`
	Bucket               string                       `json:"bucket"`
	AdvancedOptions      ElasticsearchAdvancedOptions `json:"advanced_options,omitempty"`
	VolumeType           *string                      `json:"volume_type"`
	VolumeSize           *int                         `json:"volume_size"`
	LogPublishing        ElasticsearchLogOptions      `json:"log_publishing,omitempty"`
}

func (o ElasticsearchOptions) HasNonVersionChanges() bool {
	o.ElasticsearchVersion = ""
	return !reflect.DeepEqual(o, ElasticsearchOptions{})
}

func (o ElasticsearchOptions) Validate(settings *config.Settings) error {
	if err := validateVolumeType(o.VolumeType); err != nil {
		return err
	}
	if err := validateVolumeSize(o.VolumeSize); err != nil {
		return err
	}
	return nil
}

type elasticsearchBroker struct {
	brokerDB   *gorm.DB
	catalog    *catalog.Catalog
	settings   *config.Settings
	logger     *slog.Logger
	tagManager brokertags.TagManager
	adapter    ElasticsearchAdapter
}

// InitelasticsearchBroker is the constructor for the elasticsearchBroker.
func InitElasticsearchBroker(
	ctx context.Context,
	catalog *catalog.Catalog,
	brokerDB *gorm.DB,
	settings *config.Settings,
	tagManager brokertags.TagManager,
	riverClient *river.Client[*sql.Tx],
	logger *slog.Logger,
) (base.Broker, error) {
	adapter, err := initializeAdapter(ctx, brokerDB, settings, logger, riverClient)
	if err != nil {
		return nil, err
	}

	return &elasticsearchBroker{
		brokerDB,
		catalog,
		settings,
		logger,
		tagManager,
		adapter,
	}, nil
}

// this helps the manager to respond appropriately depending on whether a service/plan needs an operation to be async
func (broker *elasticsearchBroker) AsyncOperationRequired(o base.Operation) bool {
	switch o {
	case base.DeleteOp:
		return true
	case base.CreateOp:
		return true
	case base.ModifyOp:
		return true
	case base.BindOp:
		return false
	default:
		return false
	}
}

func (broker *elasticsearchBroker) CreateInstance(id string, details domain.ProvisionDetails) error {
	newInstance := ElasticsearchInstance{}

	options := ElasticsearchOptions{}
	if len(details.RawParameters) > 0 {
		err := json.Unmarshal(details.RawParameters, &options)
		if err != nil {
			return apiresponses.ErrRawParamsInvalid
		}
		err = options.Validate(broker.settings)
		if err != nil {
			return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "validate input parameters")
		}
	}

	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&newInstance).Count(&count)
	if count != 0 {
		return apiresponses.ErrInstanceAlreadyExists
	}

	plan, planErr := broker.catalog.ElasticsearchService.FetchPlan(details.PlanID)
	if planErr != nil {
		return planErr
	}

	if options.ElasticsearchVersion != "" {
		// Check to make sure that the version specified is allowed by the plan.
		if !plan.CheckVersion(options.ElasticsearchVersion) {
			return apiresponses.NewFailureResponse(
				fmt.Errorf("%s is not a supported major version; major version must be one of: %v", options.ElasticsearchVersion, plan.ApprovedMajorVersions),
				http.StatusBadRequest,
				"checking Elasticsearch plan",
			)
		}
	}

	tags, err := broker.tagManager.GenerateTags(
		brokertags.Create,
		broker.catalog.ElasticsearchService.Name,
		plan.Name,
		brokertags.ResourceGUIDs{
			InstanceGUID:     id,
			SpaceGUID:        details.SpaceGUID,
			OrganizationGUID: details.OrganizationGUID,
		},
		false,
	)
	if err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusInternalServerError,
			"generating tags",
		)
	}

	err = newInstance.init(
		id,
		details.OrganizationGUID,
		details.SpaceGUID,
		details.ServiceID,
		plan,
		options,
		broker.settings,
		tags,
	)

	if err != nil {
		return apiresponses.NewFailureResponse(
			fmt.Errorf("there was an error initializing the instance. Error: %s", err),
			http.StatusInternalServerError,
			"initializing instance",
		)
	}

	if err := newInstance.validateAuditLogSupport(); err != nil {
		return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "validate input parameters")
	}

	// Create the elasticsearch instance.
	status, err := broker.adapter.createElasticsearch(&newInstance)
	if err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusInternalServerError,
			"creating instance",
		)
	}

	switch status {
	case base.InstanceNotCreated:
		return apiresponses.NewFailureResponse(
			fmt.Errorf("error creating the instance: %s", err),
			http.StatusInternalServerError,
			"creating instance",
		)
	case base.InstanceInProgress:
		newInstance.State = status
		err = broker.brokerDB.Create(&newInstance).Error
		if err != nil {
			return apiresponses.NewFailureResponse(
				err,
				http.StatusInternalServerError,
				"creating instance",
			)
		}
		return nil
	default:
		return apiresponses.NewFailureResponse(
			fmt.Errorf("encountered unexpected state %s, error: %s", status, err),
			http.StatusInternalServerError,
			"creating instance",
		)
	}
}

func (broker *elasticsearchBroker) ModifyInstance(id string, details domain.UpdateDetails) error {

	esInstance := ElasticsearchInstance{}
	options := ElasticsearchOptions{}
	if len(details.RawParameters) > 0 {
		err := json.Unmarshal(details.RawParameters, &options)
		if err != nil {
			return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "validate input parameters")
		}
		err = options.Validate(broker.settings)
		if err != nil {
			return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "validate input parameters")
		}
	}

	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&esInstance).Count(&count)
	if count == 0 {
		return apiresponses.ErrInstanceDoesNotExist
	}

	if esInstance.PlanID != details.PlanID {
		currentPlan, err := broker.catalog.ElasticsearchService.FetchPlan(esInstance.PlanID)
		if err != nil {
			return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "fetching current plan")
		}
		newPlan, err := broker.catalog.ElasticsearchService.FetchPlan(details.PlanID)
		if err != nil {
			return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "fetching requested plan")
		}

		if ok, err := currentPlan.CanUpgradeTo(newPlan); !ok {
			return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "validate plan change")
		}

		// A plan change cannot be combined with a version upgrade in the same call.
		if options.ElasticsearchVersion != "" {
			return apiresponses.NewFailureResponse(
				fmt.Errorf("plan change cannot be combined with an engine version upgrade; please make a separate update-service call"),
				http.StatusBadRequest,
				"validate plan change",
			)
		}

		esInstance.applyPlan(newPlan)
	}

	if options.ElasticsearchVersion != "" {
		if options.HasNonVersionChanges() {
			return apiresponses.NewFailureResponse(
				fmt.Errorf("engine version upgrade cannot be combined with other configuration options; please make a separate update-service call"),
				http.StatusBadRequest,
				"checking Elasticsearch version",
			)
		}

		if err := broker.adapter.checkCompatibleVersions(esInstance.Domain, options.ElasticsearchVersion); err != nil {
			return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "checking compatible versions")
		}

	}

	err := esInstance.update(options)
	if err != nil {
		broker.logger.Error("Updating instance failed", "err", err)
		return apiresponses.NewFailureResponse(err, http.StatusInternalServerError, "updating service instance")
	}

	if err := esInstance.validateAuditLogSupport(); err != nil {
		return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "validate input parameters")
	}

	state, err := broker.adapter.modifyElasticsearch(&esInstance)
	if err != nil {
		broker.logger.Error("AWS call updating instance failed", "err", err)
		return apiresponses.NewFailureResponse(err, http.StatusInternalServerError, "modifying Elasticsearch instance")
	}
	esInstance.State = state

	err = broker.brokerDB.Save(&esInstance).Error
	if err != nil {
		broker.logger.Error("Saving instance failed", "err", err)
		return apiresponses.NewFailureResponse(err, http.StatusInternalServerError, "saving modified service instance")
	}

	return nil
}

func (broker *elasticsearchBroker) LastOperation(id string, details domain.PollDetails) (domain.LastOperation, error) {
	lastOperation := domain.LastOperation{}
	existingInstance := ElasticsearchInstance{}

	baseInstance, err := base.FindBaseInstance(broker.brokerDB, id)
	if err != nil {
		if apiErr, ok := err.(*apiresponses.FailureResponse); ok {
			if apiErr.ValidatedStatusCode(nil) == http.StatusGone && details.OperationData != base.DeleteOp.String() {
				return lastOperation, err
			}
		} else {
			return lastOperation, err
		}
	}

	var count int64
	if err := broker.brokerDB.Where("uuid = ?", id).First(&existingInstance).Count(&count).Error; err != nil {
		if !errors.Is(err, gorm.ErrRecordNotFound) || (errors.Is(err, gorm.ErrRecordNotFound) && details.OperationData != base.DeleteOp.String()) {
			return lastOperation, apiresponses.NewFailureResponse(
				err,
				http.StatusInternalServerError,
				"find existing instance",
			)
		}
	}
	if count == 0 && details.OperationData != base.DeleteOp.String() {
		return lastOperation, apiresponses.ErrInstanceDoesNotExist
	}

	// When asynchronous deletion has finished, the instance record no longer exists, so
	// return a last operation status indicating that the deletion was successful.
	if count == 0 && details.OperationData == base.DeleteOp.String() {
		return domain.LastOperation{
			State:       domain.Succeeded,
			Description: "Successfully deleted instance",
		}, nil
	}

	var state base.InstanceState
	var needAsyncJobState bool
	var statusMessage string

	instanceOperation := base.ConvertOperationStringToConstant(details.OperationData)

	switch details.OperationData {
	case base.CreateOp.String(), base.DeleteOp.String():
		needAsyncJobState = broker.AsyncOperationRequired(instanceOperation)
	default: //all other ops use synchronous checking of aws api
		needAsyncJobState = false
	}

	if needAsyncJobState {
		asyncJobMsg, err := asyncmessage.GetLastAsyncJobMessage(broker.brokerDB, existingInstance.ServiceID, existingInstance.Uuid, instanceOperation)
		if err != nil {
			return lastOperation, apiresponses.NewFailureResponse(
				err,
				http.StatusInternalServerError,
				"get last async job message",
			)
		}
		state = asyncJobMsg.JobState.State
		statusMessage = asyncJobMsg.JobState.Message
	} else {
		instanceStatus, statusErr := broker.adapter.checkElasticsearchStatus(&existingInstance)
		if statusErr != nil {
			broker.logger.Error("Error checking Elasticsearch status", "err", statusErr)
			return lastOperation, apiresponses.NewFailureResponse(
				statusErr,
				http.StatusInternalServerError,
				"find existing instance",
			)
		}
		if err := broker.brokerDB.Save(&existingInstance).Error; err != nil {
			return lastOperation, apiresponses.NewFailureResponse(
				err,
				http.StatusInternalServerError,
				"saving updated instance",
			)
		}
		state = instanceStatus
		statusMessage = fmt.Sprintf("The service instance status is %s", state)
	}

	if state == base.InstanceGone {
		broker.brokerDB.Unscoped().Delete(&existingInstance)
		broker.brokerDB.Unscoped().Delete(&baseInstance)
	}

	broker.logger.Debug(fmt.Sprintf("LastOperation - Final\n\tstate: %s\n", state))
	return domain.LastOperation{
		State:       state.ToLastOperationState(),
		Description: statusMessage,
	}, nil
}

func (broker *elasticsearchBroker) BindInstance(id string, details domain.BindDetails) (domain.Binding, error) {
	binding := domain.Binding{
		OperationData: base.BindOp.String(),
	}
	existingInstance := ElasticsearchInstance{}

	options := ElasticsearchOptions{}
	if len(details.RawParameters) > 0 {
		err := json.Unmarshal(details.RawParameters, &options)
		if err != nil {
			return binding, apiresponses.NewFailureResponse(err, http.StatusBadRequest, "validate input parameters")
		}
		err = options.Validate(broker.settings)
		if err != nil {
			return binding, apiresponses.NewFailureResponse(err, http.StatusBadRequest, "validate input parameters")
		}
	}

	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&existingInstance).Count(&count)
	if count == 0 {
		return binding, apiresponses.ErrInstanceDoesNotExist
	}

	// Get the correct database logic depending on the type of plan
	var credentials map[string]string
	// Bind the database instance to the application.
	existingInstance.setBucket(options.Bucket) //nolint:errcheck // confirm setBucket failure semantics
	credentials, err := broker.adapter.bindElasticsearchToApp(&existingInstance)
	if err != nil {
		return binding, apiresponses.NewFailureResponse(
			fmt.Errorf("there was an error binding the service to the application: %s", err),
			http.StatusInternalServerError,
			"binding service to application",
		)
	}

	binding.Credentials = credentials

	if err := broker.brokerDB.Save(&existingInstance).Error; err != nil {
		return binding, apiresponses.NewFailureResponse(
			fmt.Errorf("there was an error saving the database instance to the application: %s", err),
			http.StatusInternalServerError,
			"saving instance",
		)
	}

	return binding, nil
}

// ElasticsearchInstanceParameters is the JSON shape returned by `cf service
// <name> --params`. Field names mirror ElasticsearchOptions' json tags
// where an equivalent exists so that what a customer sets and what they see
// back line up. Credentials and AWS resource identifiers (access keys, IAM
// policy/user ARNs, snapshot role ARNs, the generated domain name) are
// deliberately excluded: they belong to bind-time credentials, not params,
// and don't help a user configure anything.
type ElasticsearchInstanceParameters struct {
	CurrentEngine                  string `json:"current_engine"`
	CurrentElasticsearchVersion    string `json:"current_elasticsearch_version"`
	TargetElasticsearchVersion     string `json:"target_elasticsearch_version,omitempty"`
	InstanceType                   string `json:"instance_type"`
	MasterInstanceType             string `json:"master_instance_type,omitempty"`
	DataCount                      int    `json:"data_count"`
	MasterCount                    int    `json:"master_count,omitempty"`
	MasterEnabled                  bool   `json:"master_enabled"`
	VolumeSize                     int    `json:"volume_size"`
	VolumeType                     string `json:"volume_type"`
	NodeToNodeEncryption           bool   `json:"node_to_node_encryption"`
	EncryptAtRest                  bool   `json:"encrypt_at_rest"`
	AutomatedSnapshotStartHour     int    `json:"automated_snapshot_start_hour"`
	BrokerSnapshotsEnabled         bool   `json:"broker_snapshots_enabled"`
	SearchSlowLogsEnabled          bool   `json:"search_slow_logs_enabled"`
	IndexSlowLogsEnabled           bool   `json:"index_slow_logs_enabled"`
	ErrorLogsEnabled               bool   `json:"error_logs_enabled"`
	AuditLogsEnabled               bool   `json:"audit_logs_enabled"`
	IndicesFieldDataCacheSize      string `json:"indices_field_data_cache_size,omitempty"`
	IndicesQueryBoolMaxClauseCount string `json:"indices_query_bool_max_clause_count,omitempty"`
}

func (broker *elasticsearchBroker) GetInstance(id string, details domain.FetchInstanceDetails) (domain.GetInstanceDetailsSpec, error) {
	existingInstance := ElasticsearchInstance{}

	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&existingInstance).Count(&count)
	if count == 0 {
		return domain.GetInstanceDetailsSpec{}, apiresponses.ErrInstanceNotFound
	}

	engine, version := splitEngineVersion(existingInstance.ElasticsearchVersion)

	var targetVersion string
	if existingInstance.versionUpgradeInProgress() {
		_, targetVersion = splitEngineVersion(existingInstance.TargetElasticsearchVersion)
	}

	return domain.GetInstanceDetailsSpec{
		ServiceID: existingInstance.ServiceID,
		PlanID:    existingInstance.PlanID,
		Parameters: ElasticsearchInstanceParameters{
			CurrentEngine:                  engine,
			CurrentElasticsearchVersion:    version,
			TargetElasticsearchVersion:     targetVersion,
			InstanceType:                   existingInstance.InstanceType,
			MasterInstanceType:             existingInstance.MasterInstanceType,
			DataCount:                      existingInstance.DataCount,
			MasterCount:                    existingInstance.MasterCount,
			MasterEnabled:                  existingInstance.MasterEnabled,
			VolumeSize:                     existingInstance.VolumeSize,
			VolumeType:                     existingInstance.VolumeType,
			NodeToNodeEncryption:           existingInstance.NodeToNodeEncryption,
			EncryptAtRest:                  existingInstance.EncryptAtRest,
			AutomatedSnapshotStartHour:     existingInstance.AutomatedSnapshotStartHour,
			BrokerSnapshotsEnabled:         existingInstance.BrokerSnapshotsEnabled,
			SearchSlowLogsEnabled:          existingInstance.SearchSlowLogsEnabled,
			IndexSlowLogsEnabled:           existingInstance.IndexSlowLogsEnabled,
			ErrorLogsEnabled:               existingInstance.ErrorLogsEnabled,
			AuditLogsEnabled:               existingInstance.AuditLogsEnabled,
			IndicesFieldDataCacheSize:      existingInstance.IndicesFieldDataCacheSize,
			IndicesQueryBoolMaxClauseCount: existingInstance.IndicesQueryBoolMaxClauseCount,
		},
	}, nil
}

func splitEngineVersion(engineVersion string) (engine string, version string) {
	engineInfo := strings.Split(engineVersion, "_")
	engine = strings.ToLower(engineInfo[0])
	version = engineInfo[1]
	return engine, version
}

func (broker *elasticsearchBroker) DeleteInstance(id string) error {
	existingInstance := ElasticsearchInstance{}
	var count int64

	broker.brokerDB.Where("uuid = ?", id).First(&existingInstance).Count(&count)
	if count == 0 {
		return apiresponses.ErrInstanceDoesNotExist
	}

	// send async deletion request.
	status, err := broker.adapter.deleteElasticsearch(&existingInstance)
	switch status {
	case base.InstanceGone: // somehow the instance is gone already
		broker.brokerDB.Unscoped().Delete(&existingInstance)
		return nil

	case base.InstanceInProgress: // we have done an async request
		broker.brokerDB.Save(&existingInstance)
		return nil

	default:
		broker.brokerDB.Save(&existingInstance)
		return apiresponses.NewFailureResponse(
			fmt.Errorf("error deleting the instance: %s", err),
			http.StatusInternalServerError,
			"deleting instance",
		)
	}
}
