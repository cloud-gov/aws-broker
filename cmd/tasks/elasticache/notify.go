package elasticache

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"gorm.io/gorm"

	"github.com/cloud-gov/aws-broker/cmd/tasks/mailer"
	"github.com/cloud-gov/aws-broker/services/redis"
)

// NotifyOptions controls the notification pass.
type NotifyOptions struct {
	// DryRun logs without sending email or recording.
	DryRun bool
	// Now defaults to time.Now; overridable in tests.
	Now func() time.Time
	// NotifyLeadTime defaults to EngineMajorVersionNotifyLeadTime (the
	// production value). Override to preview/test the notify window
	// opening earlier relative to the apply-by date, without changing the
	// production default.
	NotifyLeadTime time.Duration
}

func (opts NotifyOptions) normalized() NotifyOptions {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.NotifyLeadTime <= 0 {
		opts.NotifyLeadTime = EngineMajorVersionNotifyLeadTime
	}
	return opts
}

// pendingNotification is one update+replication-group pair pending
// notification.
type pendingNotification struct {
	ServiceUpdateName  string
	ReplicationGroupID string
	ApplyByDate        time.Time
	Instance           redis.RedisInstance
}

// alreadyNotifiedKeys returns the set of (ServiceUpdateName,
// ReplicationGroupID) pairs already notified.
func alreadyNotifiedKeys(db *gorm.DB) (map[[2]string]bool, error) {
	var records []EngineMajorVersionNotification
	if err := db.Find(&records).Error; err != nil {
		return nil, err
	}
	keys := map[[2]string]bool{}
	for _, record := range records {
		keys[[2]string{record.ServiceUpdateName, record.ReplicationGroupID}] = true
	}
	return keys, nil
}

// findPendingNotifications discovers outstanding engine-major-version
// updates within the notify window that haven't been notified yet.
func findPendingNotifications(
	elasticacheClient ElasticacheClientInterface,
	instancesByClusterID map[string]redis.RedisInstance,
	alreadyNotified map[[2]string]bool,
	now time.Time,
	notifyLeadTime time.Duration,
) ([]pendingNotification, error) {
	replicationGroupIDs := make([]string, 0, len(instancesByClusterID))
	for clusterID := range instancesByClusterID {
		replicationGroupIDs = append(replicationGroupIDs, clusterID)
	}

	actions, err := discoverOutstandingActions(elasticacheClient, replicationGroupIDs)
	if err != nil {
		return nil, err
	}

	var pending []pendingNotification
	for _, action := range actions {
		if action.ServiceUpdateType != ServiceUpdateTypeEngineMajorVersionUpdate {
			continue
		}
		if action.ApplyByDate == nil {
			log.Printf("elasticache service update %s for replication group %s has no recommended apply-by date, cannot schedule a notification", action.ServiceUpdateName, action.ReplicationGroupID)
			continue
		}
		if !isWithinNotifyWindow(*action.ApplyByDate, now, notifyLeadTime) {
			continue
		}
		if alreadyNotified[[2]string{action.ServiceUpdateName, action.ReplicationGroupID}] {
			continue
		}
		instance, ok := instancesByClusterID[action.ReplicationGroupID]
		if !ok {
			continue
		}
		pending = append(pending, pendingNotification{
			ServiceUpdateName:  action.ServiceUpdateName,
			ReplicationGroupID: action.ReplicationGroupID,
			ApplyByDate:        *action.ApplyByDate,
			Instance:           instance,
		})
	}

	return pending, nil
}

// engineMajorVersionNotifySubject/Body render the notification email.
func engineMajorVersionNotifySubject() string {
	return "Action required: upcoming major version update for your Redis/Valkey service"
}

func engineMajorVersionNotifyBody(n pendingNotification) string {
	return fmt.Sprintf(
		"An ElastiCache major version update is scheduled to be automatically applied to\n"+
			"your Redis/Valkey service instance (cluster ID: %s) on or before %s.\n\n"+
			"This is a disruptive update: it may cause a brief failover and will update the\n"+
			"engine to a new major version. If you need to coordinate this change (e.g. test\n"+
			"compatibility, schedule a maintenance window), please do so before that date.\n\n"+
			"No action is required if you are fine with this update being applied\n"+
			"automatically. You can also apply it yourself ahead of time with:\n\n"+
			"  cf update-service <your-service-name> -c '{\"engine_version\": \"<target-version>\"}'\n\n"+
			"Questions? Contact support@cloud.gov.\n",
		n.ReplicationGroupID,
		n.ApplyByDate.Format("January 2, 2006"),
	)
}

// sendPendingNotification emails the org managers/space developers for n's
// space. Always records as notified, even with zero recipients (not
// retried).
func sendPendingNotification(ctx context.Context, cfClient CFNotifyClientInterface, m mailer.Mailer, n pendingNotification) (recipientCount int, err error) {
	emails, err := getNotifyRecipientEmails(ctx, cfClient, n.Instance.SpaceGUID)
	if err != nil {
		return 0, fmt.Errorf("could not look up notification recipients for space %s: %w", n.Instance.SpaceGUID, err)
	}
	if len(emails) == 0 {
		log.Printf("no org managers or space developers found for space %s (instance %s), nothing to notify", n.Instance.SpaceGUID, n.Instance.Uuid)
		return 0, nil
	}

	if err := m.SendEmail(emails, engineMajorVersionNotifySubject(), engineMajorVersionNotifyBody(n)); err != nil {
		return 0, fmt.Errorf("could not send notification email for replication group %s: %w", n.ReplicationGroupID, err)
	}

	return len(emails), nil
}

// NotifyUpcomingElasticacheEngineMajorVersionUpdates emails org
// managers/space developers about upcoming engine-major-version updates
// entering their notify window. Each pair is notified once, tracked via
// EngineMajorVersionNotification.
func NotifyUpcomingElasticacheEngineMajorVersionUpdates(
	db *gorm.DB,
	elasticacheClient ElasticacheClientInterface,
	cfClient CFNotifyClientInterface,
	m mailer.Mailer,
	opts NotifyOptions,
) error {
	opts = opts.normalized()

	instancesByClusterID, err := getBrokeredRedisInstancesByClusterID(db)
	if err != nil {
		return fmt.Errorf("could not list broker-managed elasticache instances: %s", err)
	}
	if len(instancesByClusterID) == 0 {
		log.Printf("no broker-managed elasticache replication groups found, nothing to notify")
		return nil
	}

	alreadyNotified, err := alreadyNotifiedKeys(db)
	if err != nil {
		return fmt.Errorf("could not load already-sent notifications: %s", err)
	}

	pending, err := findPendingNotifications(elasticacheClient, instancesByClusterID, alreadyNotified, opts.Now(), opts.NotifyLeadTime)
	if err != nil {
		return err
	}

	if len(pending) == 0 {
		log.Printf("no pending engine-major-version-update notifications for %d broker-managed replication groups", len(instancesByClusterID))
		return nil
	}

	var errs error
	for _, n := range pending {
		if opts.DryRun {
			log.Printf("[dry-run] would notify owners of space %s about service update %s (replication group %s, apply by %s)", n.Instance.SpaceGUID, n.ServiceUpdateName, n.ReplicationGroupID, n.ApplyByDate.Format(time.RFC3339))
			continue
		}

		recipientCount, err := sendPendingNotification(context.TODO(), cfClient, m, n)
		if err != nil {
			log.Printf("could not notify for service update %s, replication group %s: %s", n.ServiceUpdateName, n.ReplicationGroupID, err)
			errs = errors.Join(errs, err)
			continue
		}

		record := EngineMajorVersionNotification{
			ServiceUpdateName:  n.ServiceUpdateName,
			ReplicationGroupID: n.ReplicationGroupID,
			NotifiedAt:         opts.Now(),
		}
		if err := db.Create(&record).Error; err != nil {
			// Email was sent but failed to record -- risks a duplicate
			// send next run; surface, don't swallow.
			log.Printf("sent notification for service update %s, replication group %s (%d recipients), but failed to record it: %s", n.ServiceUpdateName, n.ReplicationGroupID, recipientCount, err)
			errs = errors.Join(errs, err)
			continue
		}

		log.Printf("notified %d recipient(s) for service update %s, replication group %s", recipientCount, n.ServiceUpdateName, n.ReplicationGroupID)
	}

	return errs
}
