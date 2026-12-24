package elasticache

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/elasticache"
	elasticacheTypes "github.com/aws/aws-sdk-go-v2/service/elasticache/types"

	"github.com/cloud-gov/aws-broker/services/redis"
	"gorm.io/gorm"
)

// Statuses meaning a service update is outstanding (not yet applied/started).
var outstandingUpdateActionStatuses = []elasticacheTypes.UpdateActionStatus{
	elasticacheTypes.UpdateActionStatusNotApplied,
	elasticacheTypes.UpdateActionStatusWaitingToStart,
}

const ServiceUpdateTypeEngineMajorVersionUpdate = elasticacheTypes.ServiceUpdateType("engine-major-version-update")
const EngineMajorVersionApplyWindow = 30 * 24 * time.Hour
const EngineMajorVersionNotifyLeadTime = 7 * 24 * time.Hour

type outstandingAction struct {
	ServiceUpdateName  string
	ReplicationGroupID string
	ServiceUpdateType  elasticacheTypes.ServiceUpdateType
	ApplyByDate        *time.Time
}

func isApplyEligible(action outstandingAction, now time.Time) bool {
	switch action.ServiceUpdateType {
	case elasticacheTypes.ServiceUpdateTypeSecurityUpdate:
		return true
	case ServiceUpdateTypeEngineMajorVersionUpdate:
		if action.ApplyByDate == nil {
			return false
		}
		return !now.Before(action.ApplyByDate.Add(-EngineMajorVersionApplyWindow))
	default:
		return false
	}
}

// isWithinNotifyWindow reports whether now has reached the notify window for
// applyByDate, where the notify window opens notifyLeadTime before the apply
// window (EngineMajorVersionApplyWindow) opens. Callers normally pass
// EngineMajorVersionNotifyLeadTime; an override is accepted so tooling can
// preview/test a longer lead time (e.g. --notify-lead-time) without changing
// the production default.
func isWithinNotifyWindow(applyByDate time.Time, now time.Time, notifyLeadTime time.Duration) bool {
	notifyWindow := EngineMajorVersionApplyWindow + notifyLeadTime
	return !now.Before(applyByDate.Add(-notifyWindow))
}

// AWS's hard limit on replication group IDs per API call.
const maxReplicationGroupIDsPerRequest = 20

// DefaultApplyBatchSize bounds how many replication groups fail over/reboot at once.
const DefaultApplyBatchSize = 5

// DefaultStaggerDelay spaces out batches so they don't all hit at once.
const DefaultStaggerDelay = 5 * time.Minute

// ApplyOptions controls batching, pacing, and dry-run preview.
type ApplyOptions struct {
	// BatchSize is replication groups per apply call, clamped to [1, 20].
	BatchSize int
	// StaggerDelay is the pause between batches (not before the first).
	StaggerDelay time.Duration
	// DryRun logs the plan without applying anything.
	DryRun bool
	// Sleep defaults to time.Sleep; overridable in tests.
	Sleep func(time.Duration)
	// Now defaults to time.Now; overridable in tests.
	Now func() time.Time
}

// DefaultApplyOptions returns the recommended production settings.
func DefaultApplyOptions() ApplyOptions {
	return ApplyOptions{
		BatchSize:    DefaultApplyBatchSize,
		StaggerDelay: DefaultStaggerDelay,
		DryRun:       false,
		Sleep:        time.Sleep,
		Now:          time.Now,
	}
}

// normalized fills in safe defaults for missing/invalid fields.
func (opts ApplyOptions) normalized() ApplyOptions {
	if opts.BatchSize <= 0 {
		opts.BatchSize = DefaultApplyBatchSize
	}
	if opts.BatchSize > maxReplicationGroupIDsPerRequest {
		opts.BatchSize = maxReplicationGroupIDsPerRequest
	}
	if opts.Sleep == nil {
		opts.Sleep = time.Sleep
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return opts
}

// chunkStrings splits ids into slices of at most size each.
func chunkStrings(ids []string, size int) [][]string {
	var chunks [][]string
	for i := 0; i < len(ids); i += size {
		end := i + size
		if end > len(ids) {
			end = len(ids)
		}
		chunks = append(chunks, ids[i:end])
	}
	return chunks
}

// getBrokeredReplicationGroupIDs returns every Redis/Valkey replication
// group ID this broker manages, across all orgs/spaces.
func getBrokeredReplicationGroupIDs(db *gorm.DB) ([]string, error) {
	rows, err := db.Model(&redis.RedisInstance{}).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var replicationGroupIDs []string
	for rows.Next() {
		var redisInstance redis.RedisInstance
		db.ScanRows(rows, &redisInstance)

		if redisInstance.ClusterID == "" {
			continue
		}
		replicationGroupIDs = append(replicationGroupIDs, redisInstance.ClusterID)
	}

	return replicationGroupIDs, nil
}

// getBrokeredRedisInstancesByClusterID returns broker-managed Redis/Valkey
// instances keyed by ClusterID.
func getBrokeredRedisInstancesByClusterID(db *gorm.DB) (map[string]redis.RedisInstance, error) {
	rows, err := db.Model(&redis.RedisInstance{}).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	instances := map[string]redis.RedisInstance{}
	for rows.Next() {
		var redisInstance redis.RedisInstance
		db.ScanRows(rows, &redisInstance)

		if redisInstance.ClusterID == "" {
			continue
		}
		instances[redisInstance.ClusterID] = redisInstance
	}

	return instances, nil
}

// outstandingUpdatesByName maps a service update name to the replication
// groups that have it outstanding.
type outstandingUpdatesByName map[string][]string

func isOutstandingUpdateActionStatus(status elasticacheTypes.UpdateActionStatus) bool {
	return slices.Contains(outstandingUpdateActionStatuses, status)
}

// discoverOutstandingActions returns all outstanding AWS update actions for
// replicationGroupIDs, regardless of type.
func discoverOutstandingActions(elasticacheClient ElasticacheClientInterface, replicationGroupIDs []string) ([]outstandingAction, error) {
	var actions []outstandingAction

	for _, chunk := range chunkStrings(replicationGroupIDs, maxReplicationGroupIDsPerRequest) {
		input := &elasticache.DescribeUpdateActionsInput{
			ReplicationGroupIds: chunk,
		}

		for {
			output, err := elasticacheClient.DescribeUpdateActions(context.TODO(), input)
			if err != nil {
				return nil, fmt.Errorf("could not describe update actions: %s", err)
			}

			for _, action := range output.UpdateActions {
				if action.ServiceUpdateName == nil || action.ReplicationGroupId == nil {
					continue
				}
				if !isOutstandingUpdateActionStatus(action.UpdateActionStatus) {
					continue
				}
				if action.ServiceUpdateStatus != elasticacheTypes.ServiceUpdateStatusAvailable {
					continue
				}
				actions = append(actions, outstandingAction{
					ServiceUpdateName:  *action.ServiceUpdateName,
					ReplicationGroupID: *action.ReplicationGroupId,
					ServiceUpdateType:  action.ServiceUpdateType,
					ApplyByDate:        action.ServiceUpdateRecommendedApplyByDate,
				})
			}

			if output.Marker == nil || *output.Marker == "" {
				break
			}
			input.Marker = output.Marker
		}
	}

	return actions, nil
}

// describeOutstandingServiceUpdates returns apply-eligible outstanding
// updates, grouped by update name.
func describeOutstandingServiceUpdates(elasticacheClient ElasticacheClientInterface, replicationGroupIDs []string, now time.Time) (outstandingUpdatesByName, error) {
	actions, err := discoverOutstandingActions(elasticacheClient, replicationGroupIDs)
	if err != nil {
		return nil, err
	}

	updates := outstandingUpdatesByName{}
	for _, action := range actions {
		if !isApplyEligible(action, now) {
			log.Printf("skipping elasticache service update %s for replication group %s: update type %q is not currently eligible to auto-apply (requires manual review or is not yet within its apply window)", action.ServiceUpdateName, action.ReplicationGroupID, action.ServiceUpdateType)
			continue
		}
		updates[action.ServiceUpdateName] = append(updates[action.ServiceUpdateName], action.ReplicationGroupID)
	}

	return updates, nil
}

// applyBatch is one planned BatchApplyUpdateAction call.
type applyBatch struct {
	ServiceUpdateName   string
	ReplicationGroupIDs []string
}

// planApplyBatches flattens outstandingUpdates into batchSize-sized batches.
func planApplyBatches(outstandingUpdates outstandingUpdatesByName, batchSize int) []applyBatch {
	var batches []applyBatch
	for serviceUpdateName, groupIDs := range outstandingUpdates {
		for _, chunk := range chunkStrings(groupIDs, batchSize) {
			batches = append(batches, applyBatch{
				ServiceUpdateName:   serviceUpdateName,
				ReplicationGroupIDs: chunk,
			})
		}
	}
	return batches
}

// isAlreadyCompleteError reports whether an UnprocessedUpdateAction's error
// message indicates the update action was already in a terminal "complete"
// status, rather than a genuine failure to apply.
func isAlreadyCompleteError(errorMessage string) bool {
	msg := strings.ToLower(errorMessage)
	return strings.Contains(msg, "not in a valid status") && strings.Contains(msg, "complete")
}

// applyOneBatch issues a single BatchApplyUpdateAction call for batch.
func applyOneBatch(elasticacheClient ElasticacheClientInterface, batch applyBatch) error {
	log.Printf("applying elasticache service update %s to replication groups: %v", batch.ServiceUpdateName, batch.ReplicationGroupIDs)

	output, err := elasticacheClient.BatchApplyUpdateAction(context.TODO(), &elasticache.BatchApplyUpdateActionInput{
		ServiceUpdateName:   aws.String(batch.ServiceUpdateName),
		ReplicationGroupIds: batch.ReplicationGroupIDs,
	})
	if err != nil {
		return fmt.Errorf("error applying service update %s to replication groups %v: %s", batch.ServiceUpdateName, batch.ReplicationGroupIDs, err)
	}

	var errs error
	for _, unprocessed := range output.UnprocessedUpdateActions {
		replicationGroupID := ""
		if unprocessed.ReplicationGroupId != nil {
			replicationGroupID = *unprocessed.ReplicationGroupId
		}
		errorMessage := ""
		if unprocessed.ErrorMessage != nil {
			errorMessage = *unprocessed.ErrorMessage
		}

		// AWS can report an update as outstanding when we describe it, then
		// finish applying it (e.g. via auto-apply or a concurrent run)
		// before we get to this apply call. That race leaves the update
		// already complete, which is the desired end state -- log it, but
		// don't treat it as a failure.
		if isAlreadyCompleteError(errorMessage) {
			log.Printf("service update %s was already complete for replication group %s, nothing to do", batch.ServiceUpdateName, replicationGroupID)
			continue
		}

		log.Printf("service update %s was not processed for replication group %s: %s", batch.ServiceUpdateName, replicationGroupID, errorMessage)
		errs = errors.Join(errs, fmt.Errorf("service update %s not processed for replication group %s: %s", batch.ServiceUpdateName, replicationGroupID, errorMessage))
	}

	for _, processed := range output.ProcessedUpdateActions {
		replicationGroupID := ""
		if processed.ReplicationGroupId != nil {
			replicationGroupID = *processed.ReplicationGroupId
		}
		log.Printf("service update %s is now %s for replication group %s", batch.ServiceUpdateName, processed.UpdateActionStatus, replicationGroupID)
	}

	return errs
}

// ApplyElasticacheServiceUpdates applies apply-eligible ElastiCache service
// updates to every broker-managed replication group. Batched and staggered
// to bound simultaneous failovers/reboots. DryRun logs the plan only.
func ApplyElasticacheServiceUpdates(db *gorm.DB, elasticacheClient ElasticacheClientInterface, opts ApplyOptions) error {
	opts = opts.normalized()

	replicationGroupIDs, err := getBrokeredReplicationGroupIDs(db)
	if err != nil {
		return fmt.Errorf("could not list broker-managed elasticache replication groups: %s", err)
	}

	if len(replicationGroupIDs) == 0 {
		log.Printf("no broker-managed elasticache replication groups found, nothing to do")
		return nil
	}

	outstandingUpdates, err := describeOutstandingServiceUpdates(elasticacheClient, replicationGroupIDs, opts.Now())
	if err != nil {
		return err
	}

	if len(outstandingUpdates) == 0 {
		log.Printf("no apply-eligible elasticache service updates found for %d broker-managed replication groups", len(replicationGroupIDs))
		return nil
	}

	batches := planApplyBatches(outstandingUpdates, opts.BatchSize)

	if opts.DryRun {
		log.Printf("[dry-run] would apply %d outstanding service update(s) across %d replication group(s) in %d batch(es) of up to %d, staggered %s apart:", len(outstandingUpdates), len(replicationGroupIDs), len(batches), opts.BatchSize, opts.StaggerDelay)
		for i, batch := range batches {
			log.Printf("[dry-run] batch %d/%d: service update %s -> replication groups %v", i+1, len(batches), batch.ServiceUpdateName, batch.ReplicationGroupIDs)
		}
		return nil
	}

	var errs error
	for i, batch := range batches {
		if i > 0 && opts.StaggerDelay > 0 {
			opts.Sleep(opts.StaggerDelay)
		}
		if err := applyOneBatch(elasticacheClient, batch); err != nil {
			errs = errors.Join(errs, err)
			continue
		}
	}

	return errs
}
