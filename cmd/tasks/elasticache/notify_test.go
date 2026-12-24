package elasticache

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/elasticache"
	elasticacheTypes "github.com/aws/aws-sdk-go-v2/service/elasticache/types"
	"github.com/cloudfoundry/go-cfclient/v3/resource"

	"github.com/cloud-gov/aws-broker/base"
	"github.com/cloud-gov/aws-broker/helpers/request"
	"github.com/cloud-gov/aws-broker/services/redis"
)

type mockCFNotifyClient struct {
	space    *resource.Space
	spaceErr error

	orgUsers    []*resource.User
	orgUsersErr error

	spaceUsers    []*resource.User
	spaceUsersErr error
}

func (m *mockCFNotifyClient) GetSpace(ctx context.Context, spaceGUID string) (*resource.Space, error) {
	if m.spaceErr != nil {
		return nil, m.spaceErr
	}
	return m.space, nil
}

func (m *mockCFNotifyClient) ListOrganizationUsersWithRole(ctx context.Context, organizationGUID string, roleTypes []resource.OrganizationRoleType) ([]*resource.User, error) {
	if m.orgUsersErr != nil {
		return nil, m.orgUsersErr
	}
	return m.orgUsers, nil
}

func (m *mockCFNotifyClient) ListSpaceUsersWithRole(ctx context.Context, spaceGUID string, roleTypes []resource.SpaceRoleType) ([]*resource.User, error) {
	if m.spaceUsersErr != nil {
		return nil, m.spaceUsersErr
	}
	return m.spaceUsers, nil
}

func spaceWithOrg(orgGUID string) *resource.Space {
	return &resource.Space{
		Relationships: &resource.SpaceRelationships{
			Organization: &resource.ToOneRelationship{
				Data: &resource.Relationship{GUID: orgGUID},
			},
		},
	}
}

func TestGetNotifyRecipientEmails(t *testing.T) {
	testCases := map[string]struct {
		mockClient *mockCFNotifyClient
		wantEmails []string
		expectErr  bool
	}{
		"org managers and space developers are combined and deduplicated": {
			mockClient: &mockCFNotifyClient{
				space:      spaceWithOrg("org-1"),
				orgUsers:   []*resource.User{{Username: "manager@example.com"}, {Username: "shared@example.com"}},
				spaceUsers: []*resource.User{{Username: "shared@example.com"}, {Username: "dev@example.com"}},
			},
			wantEmails: []string{"manager@example.com", "shared@example.com", "dev@example.com"},
		},
		"users with invalid or missing email usernames are dropped": {
			mockClient: &mockCFNotifyClient{
				space:      spaceWithOrg("org-1"),
				orgUsers:   []*resource.User{{Username: "not-an-email"}, {Username: ""}},
				spaceUsers: []*resource.User{{Username: "dev@example.com"}},
			},
			wantEmails: []string{"dev@example.com"},
		},
		"space with no organization relationship returns no emails": {
			mockClient: &mockCFNotifyClient{
				space: &resource.Space{},
			},
			wantEmails: nil,
		},
		"get space error propagates": {
			mockClient: &mockCFNotifyClient{spaceErr: errors.New("boom")},
			expectErr:  true,
		},
		"org users error propagates": {
			mockClient: &mockCFNotifyClient{space: spaceWithOrg("org-1"), orgUsersErr: errors.New("boom")},
			expectErr:  true,
		},
		"space users error propagates": {
			mockClient: &mockCFNotifyClient{space: spaceWithOrg("org-1"), spaceUsersErr: errors.New("boom")},
			expectErr:  true,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			emails, err := getNotifyRecipientEmails(context.Background(), test.mockClient, "space-1")
			if err != nil && !test.expectErr {
				t.Fatal(err)
			}
			if err == nil && test.expectErr {
				t.Fatal("expected error, got nil")
			}
			if test.expectErr {
				return
			}
			if len(emails) != len(test.wantEmails) {
				t.Fatalf("expected emails %v, got %v", test.wantEmails, emails)
			}
			for i, want := range test.wantEmails {
				if emails[i] != want {
					t.Fatalf("expected emails %v, got %v", test.wantEmails, emails)
				}
			}
		})
	}
}

type mockMailer struct {
	sent []sentEmail
	err  error
}

type sentEmail struct {
	to      []string
	subject string
	body    string
}

func (m *mockMailer) SendEmail(to []string, subject string, body string) error {
	if m.err != nil {
		return m.err
	}
	m.sent = append(m.sent, sentEmail{to: to, subject: subject, body: body})
	return nil
}

func TestFindPendingNotifications(t *testing.T) {
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	instances := map[string]redis.RedisInstance{
		"cluster-1": {Instance: base.Instance{Uuid: "uuid-1"}, ClusterID: "cluster-1"},
	}

	testCases := map[string]struct {
		mockClient      *mockElasticacheServiceUpdatesClient
		alreadyNotified map[[2]string]bool
		wantCount       int
	}{
		"within notify window and not yet notified is pending": {
			mockClient: &mockElasticacheServiceUpdatesClient{
				describeUpdateActionsOutput: &elasticache.DescribeUpdateActionsOutput{
					UpdateActions: []elasticacheTypes.UpdateAction{
						{
							ServiceUpdateName:                   aws.String("update-major"),
							ReplicationGroupId:                  aws.String("cluster-1"),
							UpdateActionStatus:                  elasticacheTypes.UpdateActionStatusNotApplied,
							ServiceUpdateStatus:                 elasticacheTypes.ServiceUpdateStatusAvailable,
							ServiceUpdateType:                   ServiceUpdateTypeEngineMajorVersionUpdate,
							ServiceUpdateRecommendedApplyByDate: aws.Time(now.Add(35 * 24 * time.Hour)),
						},
					},
				},
			},
			alreadyNotified: map[[2]string]bool{},
			wantCount:       1,
		},
		"outside notify window is not pending": {
			mockClient: &mockElasticacheServiceUpdatesClient{
				describeUpdateActionsOutput: &elasticache.DescribeUpdateActionsOutput{
					UpdateActions: []elasticacheTypes.UpdateAction{
						{
							ServiceUpdateName:                   aws.String("update-major"),
							ReplicationGroupId:                  aws.String("cluster-1"),
							UpdateActionStatus:                  elasticacheTypes.UpdateActionStatusNotApplied,
							ServiceUpdateStatus:                 elasticacheTypes.ServiceUpdateStatusAvailable,
							ServiceUpdateType:                   ServiceUpdateTypeEngineMajorVersionUpdate,
							ServiceUpdateRecommendedApplyByDate: aws.Time(now.Add(40 * 24 * time.Hour)),
						},
					},
				},
			},
			alreadyNotified: map[[2]string]bool{},
			wantCount:       0,
		},
		"already notified is not pending again": {
			mockClient: &mockElasticacheServiceUpdatesClient{
				describeUpdateActionsOutput: &elasticache.DescribeUpdateActionsOutput{
					UpdateActions: []elasticacheTypes.UpdateAction{
						{
							ServiceUpdateName:                   aws.String("update-major"),
							ReplicationGroupId:                  aws.String("cluster-1"),
							UpdateActionStatus:                  elasticacheTypes.UpdateActionStatusNotApplied,
							ServiceUpdateStatus:                 elasticacheTypes.ServiceUpdateStatusAvailable,
							ServiceUpdateType:                   ServiceUpdateTypeEngineMajorVersionUpdate,
							ServiceUpdateRecommendedApplyByDate: aws.Time(now.Add(35 * 24 * time.Hour)),
						},
					},
				},
			},
			alreadyNotified: map[[2]string]bool{{"update-major", "cluster-1"}: true},
			wantCount:       0,
		},
		"security-update type is not an engine-major-version-update, never pending": {
			mockClient: &mockElasticacheServiceUpdatesClient{
				describeUpdateActionsOutput: &elasticache.DescribeUpdateActionsOutput{
					UpdateActions: []elasticacheTypes.UpdateAction{
						{
							ServiceUpdateName:   aws.String("update-security"),
							ReplicationGroupId:  aws.String("cluster-1"),
							UpdateActionStatus:  elasticacheTypes.UpdateActionStatusNotApplied,
							ServiceUpdateStatus: elasticacheTypes.ServiceUpdateStatusAvailable,
							ServiceUpdateType:   elasticacheTypes.ServiceUpdateTypeSecurityUpdate,
						},
					},
				},
			},
			alreadyNotified: map[[2]string]bool{},
			wantCount:       0,
		},
		"no apply-by date is never pending": {
			mockClient: &mockElasticacheServiceUpdatesClient{
				describeUpdateActionsOutput: &elasticache.DescribeUpdateActionsOutput{
					UpdateActions: []elasticacheTypes.UpdateAction{
						{
							ServiceUpdateName:   aws.String("update-major"),
							ReplicationGroupId:  aws.String("cluster-1"),
							UpdateActionStatus:  elasticacheTypes.UpdateActionStatusNotApplied,
							ServiceUpdateStatus: elasticacheTypes.ServiceUpdateStatusAvailable,
							ServiceUpdateType:   ServiceUpdateTypeEngineMajorVersionUpdate,
						},
					},
				},
			},
			alreadyNotified: map[[2]string]bool{},
			wantCount:       0,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			pending, err := findPendingNotifications(test.mockClient, instances, test.alreadyNotified, now, EngineMajorVersionNotifyLeadTime)
			if err != nil {
				t.Fatal(err)
			}
			if len(pending) != test.wantCount {
				t.Fatalf("expected %d pending notifications, got %d: %+v", test.wantCount, len(pending), pending)
			}
		})
	}
}

func TestNotifyUpcomingElasticacheEngineMajorVersionUpdates(t *testing.T) {
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)

	t.Run("sends email and records notification exactly once across repeated runs", func(t *testing.T) {
		db := testDBInit(t)
		if err := db.AutoMigrate(&EngineMajorVersionNotification{}); err != nil {
			t.Fatalf("could not migrate notification table: %s", err)
		}

		instance := &redis.RedisInstance{
			Instance: base.Instance{
				Uuid: "uuid-1",
				Request: request.Request{
					SpaceGUID: "space-1",
				},
			},
			ClusterID: "cluster-1",
		}
		if err := db.Create(instance).Error; err != nil {
			t.Fatalf("could not seed instance: %s", err)
		}

		elasticacheClient := &mockElasticacheServiceUpdatesClient{
			describeUpdateActionsOutput: &elasticache.DescribeUpdateActionsOutput{
				UpdateActions: []elasticacheTypes.UpdateAction{
					{
						ServiceUpdateName:                   aws.String("update-major"),
						ReplicationGroupId:                  aws.String("cluster-1"),
						UpdateActionStatus:                  elasticacheTypes.UpdateActionStatusNotApplied,
						ServiceUpdateStatus:                 elasticacheTypes.ServiceUpdateStatusAvailable,
						ServiceUpdateType:                   ServiceUpdateTypeEngineMajorVersionUpdate,
						ServiceUpdateRecommendedApplyByDate: aws.Time(now.Add(35 * 24 * time.Hour)),
					},
				},
			},
		}
		cfClient := &mockCFNotifyClient{
			space:      spaceWithOrg("org-1"),
			orgUsers:   []*resource.User{{Username: "manager@example.com"}},
			spaceUsers: []*resource.User{{Username: "dev@example.com"}},
		}
		mailer := &mockMailer{}

		opts := NotifyOptions{Now: func() time.Time { return now }}

		if err := NotifyUpcomingElasticacheEngineMajorVersionUpdates(db, elasticacheClient, cfClient, mailer, opts); err != nil {
			t.Fatal(err)
		}
		if len(mailer.sent) != 1 {
			t.Fatalf("expected 1 email sent, got %d", len(mailer.sent))
		}
		if len(mailer.sent[0].to) != 2 {
			t.Fatalf("expected 2 recipients, got %d: %v", len(mailer.sent[0].to), mailer.sent[0].to)
		}

		var count int64
		db.Model(&EngineMajorVersionNotification{}).Count(&count)
		if count != 1 {
			t.Fatalf("expected 1 notification record, got %d", count)
		}

		// Second run: must not re-send.
		if err := NotifyUpcomingElasticacheEngineMajorVersionUpdates(db, elasticacheClient, cfClient, mailer, opts); err != nil {
			t.Fatal(err)
		}
		if len(mailer.sent) != 1 {
			t.Fatalf("expected still only 1 email sent after second run, got %d", len(mailer.sent))
		}
	})

	t.Run("dry run never sends email or records notification", func(t *testing.T) {
		db := testDBInit(t)
		if err := db.AutoMigrate(&EngineMajorVersionNotification{}); err != nil {
			t.Fatalf("could not migrate notification table: %s", err)
		}

		instance := &redis.RedisInstance{
			Instance: base.Instance{
				Uuid: "uuid-1",
				Request: request.Request{
					SpaceGUID: "space-1",
				},
			},
			ClusterID: "cluster-1",
		}
		if err := db.Create(instance).Error; err != nil {
			t.Fatalf("could not seed instance: %s", err)
		}

		elasticacheClient := &mockElasticacheServiceUpdatesClient{
			describeUpdateActionsOutput: &elasticache.DescribeUpdateActionsOutput{
				UpdateActions: []elasticacheTypes.UpdateAction{
					{
						ServiceUpdateName:                   aws.String("update-major"),
						ReplicationGroupId:                  aws.String("cluster-1"),
						UpdateActionStatus:                  elasticacheTypes.UpdateActionStatusNotApplied,
						ServiceUpdateStatus:                 elasticacheTypes.ServiceUpdateStatusAvailable,
						ServiceUpdateType:                   ServiceUpdateTypeEngineMajorVersionUpdate,
						ServiceUpdateRecommendedApplyByDate: aws.Time(now.Add(35 * 24 * time.Hour)),
					},
				},
			},
		}
		cfClient := &mockCFNotifyClient{space: spaceWithOrg("org-1"), orgUsers: []*resource.User{{Username: "manager@example.com"}}}
		mailer := &mockMailer{}

		opts := NotifyOptions{DryRun: true, Now: func() time.Time { return now }}

		if err := NotifyUpcomingElasticacheEngineMajorVersionUpdates(db, elasticacheClient, cfClient, mailer, opts); err != nil {
			t.Fatal(err)
		}
		if len(mailer.sent) != 0 {
			t.Fatalf("expected no email sent in dry-run, got %d", len(mailer.sent))
		}
		var count int64
		db.Model(&EngineMajorVersionNotification{}).Count(&count)
		if count != 0 {
			t.Fatalf("expected no notification record in dry-run, got %d", count)
		}
	})

	t.Run("no broker-managed instances is a no-op", func(t *testing.T) {
		db := testDBInit(t)
		if err := db.AutoMigrate(&EngineMajorVersionNotification{}); err != nil {
			t.Fatalf("could not migrate notification table: %s", err)
		}

		elasticacheClient := &mockElasticacheServiceUpdatesClient{}
		cfClient := &mockCFNotifyClient{}
		mailer := &mockMailer{}

		if err := NotifyUpcomingElasticacheEngineMajorVersionUpdates(db, elasticacheClient, cfClient, mailer, NotifyOptions{Now: func() time.Time { return now }}); err != nil {
			t.Fatal(err)
		}
		if len(mailer.sent) != 0 {
			t.Fatalf("expected no email sent, got %d", len(mailer.sent))
		}
	})

	t.Run("mailer error is surfaced and notification is not recorded as sent", func(t *testing.T) {
		db := testDBInit(t)
		if err := db.AutoMigrate(&EngineMajorVersionNotification{}); err != nil {
			t.Fatalf("could not migrate notification table: %s", err)
		}

		instance := &redis.RedisInstance{
			Instance: base.Instance{
				Uuid: "uuid-1",
				Request: request.Request{
					SpaceGUID: "space-1",
				},
			},
			ClusterID: "cluster-1",
		}
		if err := db.Create(instance).Error; err != nil {
			t.Fatalf("could not seed instance: %s", err)
		}

		elasticacheClient := &mockElasticacheServiceUpdatesClient{
			describeUpdateActionsOutput: &elasticache.DescribeUpdateActionsOutput{
				UpdateActions: []elasticacheTypes.UpdateAction{
					{
						ServiceUpdateName:                   aws.String("update-major"),
						ReplicationGroupId:                  aws.String("cluster-1"),
						UpdateActionStatus:                  elasticacheTypes.UpdateActionStatusNotApplied,
						ServiceUpdateStatus:                 elasticacheTypes.ServiceUpdateStatusAvailable,
						ServiceUpdateType:                   ServiceUpdateTypeEngineMajorVersionUpdate,
						ServiceUpdateRecommendedApplyByDate: aws.Time(now.Add(35 * 24 * time.Hour)),
					},
				},
			},
		}
		cfClient := &mockCFNotifyClient{space: spaceWithOrg("org-1"), orgUsers: []*resource.User{{Username: "manager@example.com"}}}
		mailer := &mockMailer{err: errors.New("smtp boom")}

		err := NotifyUpcomingElasticacheEngineMajorVersionUpdates(db, elasticacheClient, cfClient, mailer, NotifyOptions{Now: func() time.Time { return now }})
		if err == nil {
			t.Fatal("expected error from mailer failure")
		}

		var count int64
		db.Model(&EngineMajorVersionNotification{}).Count(&count)
		if count != 0 {
			t.Fatalf("expected no notification record when send failed, got %d", count)
		}
	})
}
