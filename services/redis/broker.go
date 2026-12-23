package redis

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"code.cloudfoundry.org/brokerapi/v13/domain"
	"code.cloudfoundry.org/brokerapi/v13/domain/apiresponses"

	brokertags "github.com/cloud-gov/go-broker-tags"
	"github.com/riverqueue/river"
	"gorm.io/gorm"

	"github.com/cloud-gov/aws-broker/asyncmessage"
	"github.com/cloud-gov/aws-broker/base"
	"github.com/cloud-gov/aws-broker/catalog"
	"github.com/cloud-gov/aws-broker/config"
)

type RedisOptions struct {
	Engine        string `json:"engine"`
	EngineVersion string `json:"engine_version"`
}

func (r RedisOptions) Validate(settings *config.Settings) error {
	return nil
}

type redisBroker struct {
	brokerDB   *gorm.DB
	catalog    *catalog.Catalog
	settings   *config.Settings
	logger     *slog.Logger
	tagManager brokertags.TagManager
	adapter    redisAdapter
}

// InitRedisBroker is the constructor for the redisBroker.
func InitRedisBroker(
	ctx context.Context,
	catalog *catalog.Catalog,
	brokerDB *gorm.DB,
	settings *config.Settings,
	tagManager brokertags.TagManager,
	riverClient *river.Client[*sql.Tx],
	logger *slog.Logger,
) (base.Broker, error) {
	adapter, err := initializeAdapter(ctx, settings, brokerDB, logger, riverClient)
	if err != nil {
		return nil, err
	}

	return &redisBroker{brokerDB, catalog, settings, logger, tagManager, adapter}, nil
}

// this helps the manager to respond appropriately depending on whether a service/plan needs an operation to be async
func (broker *redisBroker) AsyncOperationRequired(o base.Operation) bool {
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

func (broker *redisBroker) parseOptionsFromRequest(
	rawParameters json.RawMessage,
) (RedisOptions, error) {
	options := RedisOptions{}
	if len(rawParameters) > 0 {
		err := json.Unmarshal(rawParameters, &options)
		if err != nil {
			return options, err
		}
		err = options.Validate(broker.settings)
		if err != nil {
			return options, err
		}
	}
	return options, nil
}

func (broker *redisBroker) CreateInstance(id string, details domain.ProvisionDetails) error {
	newInstance := RedisInstance{}

	options, err := broker.parseOptionsFromRequest(details.RawParameters)
	if err != nil {
		return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "invalid input parameters")
	}

	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&newInstance).Count(&count)
	if count != 0 {
		return apiresponses.ErrInstanceAlreadyExists
	}

	plan, planErr := broker.catalog.RedisService.FetchPlan(details.PlanID)
	if planErr != nil {
		return planErr
	}

	tags, err := broker.tagManager.GenerateTags(
		brokertags.Create,
		broker.catalog.RedisService.Name,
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

	// A new instance has no current engine, so this restricts creation to the
	// engine the plan provisions.
	if err := validateEngine("", plan, options); err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusBadRequest,
			"checking Redis engine",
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

	err = validateEngineAndVersion(&newInstance, plan, options)
	if err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusBadRequest,
			"checking Redis plan",
		)
	}

	// Create the redis instance.
	status, err := broker.adapter.createRedis(&newInstance)
	if err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusInternalServerError,
			"creating Redis instance",
		)
	}

	switch status {
	case base.InstanceNotCreated:
		return apiresponses.NewFailureResponse(
			fmt.Errorf("error creating the instance: %s", err),
			http.StatusInternalServerError,
			"creating Redis instance",
		)
	case base.InstanceInProgress:
		newInstance.State = status
		err = broker.brokerDB.Create(&newInstance).Error
		if err != nil {
			return apiresponses.NewFailureResponse(
				err,
				http.StatusInternalServerError,
				"creating Redis instance",
			)
		}
		return nil
	default:
		return apiresponses.NewFailureResponse(
			fmt.Errorf("encountered unexpected state %s, error: %s", status, err),
			http.StatusInternalServerError,
			"creating Redis instance",
		)
	}
}

func (broker *redisBroker) ModifyInstance(id string, details domain.UpdateDetails) error {
	existingInstance := &RedisInstance{}

	// Load the existing instance provided.
	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(existingInstance).Count(&count)
	if count == 0 {
		return apiresponses.ErrInstanceDoesNotExist
	}

	options, err := broker.parseOptionsFromRequest(details.RawParameters)
	if err != nil {
		return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "invalid input parameters")
	}

	// Fetch the new plan that has been requested.
	newPlan, err := broker.catalog.RedisService.FetchPlan(details.PlanID)
	if err != nil {
		return apiresponses.NewFailureResponse(err, http.StatusBadRequest, "fetch Elasticache plan")
	}

	tags, err := broker.tagManager.GenerateTags(
		brokertags.Update,
		broker.catalog.RedisService.Name,
		newPlan.Name,
		brokertags.ResourceGUIDs{
			InstanceGUID: id,
		},
		true,
	)
	if err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusInternalServerError,
			"generate tags",
		)
	}

	// An existing instance may keep the engine it is already running even if
	// its plan now provisions a different one. Must run before modify(), which
	// resolves the engine from the options.
	if err := validateEngine(existingInstance.Engine, newPlan, options); err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusBadRequest,
			"checking Redis engine",
		)
	}

	if err := validateShardCountChange(existingInstance, newPlan); err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusBadRequest,
			"checking Redis shard count",
		)
	}

	modifiedInstance := existingInstance.modify(options, &newPlan, tags)

	err = validateEngineAndVersion(modifiedInstance, newPlan, options)
	if err != nil {
		return apiresponses.NewFailureResponse(
			err,
			http.StatusBadRequest,
			"checking Redis plan",
		)
	}

	// Modify the database instance.
	status, err := broker.adapter.modifyRedis(modifiedInstance)

	switch status {
	case base.InstanceNotModified:
		return apiresponses.NewFailureResponse(
			fmt.Errorf("error modifying the instance: %s", err),
			http.StatusInternalServerError,
			"modify Elasticache instance",
		)
	case base.InstanceInProgress:
		// Update the existing instance in the broker.
		modifiedInstance.State = status
		err = broker.brokerDB.Save(modifiedInstance).Error
		if err != nil {
			return apiresponses.NewFailureResponse(
				err,
				http.StatusInternalServerError,
				"modify Elasticache instance",
			)
		}
		return nil
	default:
		return apiresponses.NewFailureResponse(
			fmt.Errorf("encountered unexpected state %s, error: %s", status, err),
			http.StatusInternalServerError,
			"modify Elasticache instance",
		)
	}
}

func (broker *redisBroker) LastOperation(id string, details domain.PollDetails) (domain.LastOperation, error) {
	lastOperation := domain.LastOperation{}
	existingInstance := RedisInstance{}

	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&existingInstance).Count(&count)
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
	var instanceOperation base.Operation
	var statusMessage string

	switch details.OperationData {
	case base.ModifyOp.String():
		needAsyncJobState = broker.AsyncOperationRequired(base.ModifyOp)
		instanceOperation = base.ModifyOp
	case base.DeleteOp.String():
		needAsyncJobState = broker.AsyncOperationRequired(base.DeleteOp)
		instanceOperation = base.DeleteOp
	default:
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
		redisState, err := broker.adapter.checkRedisStatus(&existingInstance)
		if err != nil {
			broker.logger.Error("Error checking Redis status", "err", err)
			return lastOperation, apiresponses.NewFailureResponse(
				err,
				http.StatusInternalServerError,
				"check Redis status",
			)
		}
		state = redisState
		statusMessage = fmt.Sprintf("The status is %s", state)
	}

	return domain.LastOperation{
		State:       state.ToLastOperationState(),
		Description: statusMessage,
	}, nil
}

func (broker *redisBroker) BindInstance(id string, details domain.BindDetails) (domain.Binding, error) {
	binding := domain.Binding{
		OperationData: base.BindOp.String(),
	}
	existingInstance := RedisInstance{}

	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&existingInstance).Count(&count)
	if count == 0 {
		return binding, apiresponses.ErrInstanceDoesNotExist
	}

	password, err := existingInstance.decryptCredential(broker.settings.EncryptionKey)
	if err != nil {
		return binding, apiresponses.NewFailureResponse(
			fmt.Errorf("unable to get instance password: %s", err),
			http.StatusInternalServerError,
			"get instance password",
		)
	}

	var credentials map[string]string
	// Bind the database instance to the application.
	originalInstanceState := existingInstance.State
	if credentials, err = broker.adapter.bindRedisToApp(&existingInstance, password); err != nil {
		return binding, apiresponses.NewFailureResponse(
			fmt.Errorf("there was an error binding the instance to the application: %s", err),
			http.StatusInternalServerError,
			"get instance password",
		)
	}

	binding.Credentials = credentials

	// If the state of the instance has changed, update it.
	if existingInstance.State != originalInstanceState {
		if err := broker.brokerDB.Save(&existingInstance).Error; err != nil {
			return binding, apiresponses.NewFailureResponse(
				fmt.Errorf("there was an error saving the instance to the application: %s", err),
				http.StatusInternalServerError,
				"saving instance",
			)
		}
	}

	return binding, nil
}

// RedisInstanceParameters is the JSON shape returned by `cf service <name>
// --params`. Field names mirror the Options struct's json tags where an
// equivalent exists so that what a customer sets and what they see back
// line up.
type RedisInstanceParameters struct {
	CurrentEngine              string `json:"current_engine"`
	CurrentRedisEngineVersion  string `json:"current_redis_engine_version"`
	ClusterModeEnabled         bool   `json:"cluster_mode_enabled"`
	ShardCount                 int    `json:"shard_count"`
	ReplicasPerShard           int    `json:"replicas_per_shard"`
	NodeType                   string `json:"node_type"`
	NumberCacheClusters        int    `json:"number_cache_clusters,omitempty"`
	AutomaticFailoverEnabled   bool   `json:"automatic_failover_enabled"`
	SnapshotRetentionLimit     int    `json:"snapshot_retention_limit"`
	PreferredMaintenanceWindow string `json:"preferred_maintenance_window"`
}

func (broker *redisBroker) GetInstance(id string, details domain.FetchInstanceDetails) (domain.GetInstanceDetailsSpec, error) {
	existingInstance := RedisInstance{}

	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&existingInstance).Count(&count)
	if count == 0 {
		return domain.GetInstanceDetailsSpec{}, apiresponses.ErrInstanceNotFound
	}

	return domain.GetInstanceDetailsSpec{
		ServiceID: existingInstance.ServiceID,
		PlanID:    existingInstance.PlanID,
		Parameters: RedisInstanceParameters{
			CurrentEngine:              existingInstance.Engine,
			CurrentRedisEngineVersion:  existingInstance.EngineVersion,
			ClusterModeEnabled:         existingInstance.ClusterModeEnabled(),
			ShardCount:                 existingInstance.NumNodeGroups,
			ReplicasPerShard:           existingInstance.ReplicasPerNodeGroup,
			NodeType:                   existingInstance.CacheNodeType,
			NumberCacheClusters:        existingInstance.NumCacheClusters,
			AutomaticFailoverEnabled:   existingInstance.AutomaticFailoverEnabled,
			SnapshotRetentionLimit:     existingInstance.SnapshotRetentionLimit,
			PreferredMaintenanceWindow: existingInstance.PreferredMaintenanceWindow,
		},
	}, nil
}

func (broker *redisBroker) DeleteInstance(id string) error {
	existingInstance := RedisInstance{}
	var count int64
	broker.brokerDB.Where("uuid = ?", id).First(&existingInstance).Count(&count)
	if count == 0 {
		return apiresponses.ErrInstanceDoesNotExist
	}

	// Delete the database instance.
	status, err := broker.adapter.deleteRedis(&existingInstance)
	if err != nil {
		return apiresponses.NewFailureResponse(
			fmt.Errorf("there was an error deleting the instance: %s", err),
			http.StatusInternalServerError,
			"delete instance",
		)
	}

	switch status {
	case base.InstanceNotGone:
		return apiresponses.NewFailureResponse(fmt.Errorf("error deleting the instance: %s", err), http.StatusInternalServerError, "delete Redis instance")
	case base.InstanceInProgress:
		return nil
	default:
		return apiresponses.NewFailureResponse(fmt.Errorf("encountered unexpected state %s, error: %s", status, err), http.StatusInternalServerError, "delete Redis instance")
	}
}

// validateEngine enforces that an instance runs either the engine it already
// has or the engine its plan provisions.
func validateEngine(currentEngine string, plan catalog.RedisPlan, options RedisOptions) error {
	if options.Engine == "" || options.Engine == currentEngine {
		return nil
	}
	if options.Engine != plan.Engine {
		allowed := []string{plan.Engine}
		if currentEngine != "" && currentEngine != plan.Engine {
			allowed = append(allowed, currentEngine)
		}
		return fmt.Errorf(
			"%s is not an available engine for this instance; engine must be one of: %s",
			options.Engine,
			strings.Join(allowed, ", "),
		)
	}
	return nil
}

func validateEngineAndVersion(i *RedisInstance, plan catalog.RedisPlan, options RedisOptions) error {
	if options.EngineVersion != "" {
		// Check to make sure that the version specified is allowed for the engine
		if !plan.CheckVersion(options.EngineVersion, i.Engine) {
			return fmt.Errorf("%s is not a supported major version; major version must be one of: %s", options.EngineVersion, strings.Join(plan.GetApprovedVersions(i.Engine), ", "))
		}
	}
	return nil
}

// validateShardCountChange enforces the shard/cluster-mode transitions AWS
// supports for an online ModifyReplicationGroup:
func validateShardCountChange(existing *RedisInstance, newPlan catalog.RedisPlan) error {
	if existing.ClusterID == "" {
		return nil
	}

	existingClusterModeEnabled := existing.ClusterModeEnabled()
	newClusterModeEnabled := newPlan.ClusterModeEnabled()

	if existingClusterModeEnabled && !newClusterModeEnabled {
		return fmt.Errorf(
			"cannot change plan: switching from cluster mode enabled to cluster mode disabled is not supported; to migrate, provision a new instance and migrate data",
		)
	}

	if existingClusterModeEnabled && newClusterModeEnabled {
		if newPlan.NumNodeGroups < existing.NumNodeGroups {
			return fmt.Errorf(
				"cannot change plan: reducing the number of shards (from %d to %d) is not supported, as it may result in data loss; to scale down, provision a new instance and migrate data",
				existing.NumNodeGroups, newPlan.NumNodeGroups,
			)
		}
		return nil
	}

	if !existingClusterModeEnabled && newClusterModeEnabled {
		existingNodeCount := existing.NumCacheClusters
		if existingNodeCount <= 0 {
			existingNodeCount = 1
		}
		if newPlan.NumNodeGroups < existingNodeCount {
			return fmt.Errorf(
				"cannot change plan: migrating to cluster mode requires a plan with at least as many shards (%d requested) as the current plan's node count (%d); choose a cluster-mode-enabled plan with %d or more shards",
				newPlan.NumNodeGroups, existingNodeCount, existingNodeCount,
			)
		}
		return nil
	}

	return nil
}
