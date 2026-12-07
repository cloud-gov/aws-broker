package elasticsearch

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/cloud-gov/aws-broker/base"
	"github.com/cloud-gov/aws-broker/testutil"

	"github.com/aws/aws-sdk-go-v2/service/opensearch"
	opensearchTypes "github.com/aws/aws-sdk-go-v2/service/opensearch/types"
	"github.com/go-test/deep"
)

func TestGetOpensearchInstanceTypeEnum(t *testing.T) {
	testCases := map[string]struct {
		instanceType string
		expected     opensearchTypes.OpenSearchPartitionInstanceType
		expectErr    bool
	}{
		"r7g medium": {
			instanceType: "r7g.medium.search",
			expected:     opensearchTypes.OpenSearchPartitionInstanceType("r7g.medium.search"),
		},
		"r7g large": {
			instanceType: "r7g.large.search",
			expected:     opensearchTypes.OpenSearchPartitionInstanceType("r7g.large.search"),
		},
		"r7g xlarge": {
			instanceType: "r7g.xlarge.search",
			expected:     opensearchTypes.OpenSearchPartitionInstanceType("r7g.xlarge.search"),
		},
		"r7g 2xlarge": {
			instanceType: "r7g.2xlarge.search",
			expected:     opensearchTypes.OpenSearchPartitionInstanceType("r7g.2xlarge.search"),
		},
		"m7g large": {
			instanceType: "m7g.large.search",
			expected:     opensearchTypes.OpenSearchPartitionInstanceType("m7g.large.search"),
		},
		"m5 2xlarge": {
			instanceType: "m5.2xlarge.search",
			expected:     opensearchTypes.OpenSearchPartitionInstanceTypeM52xlargeSearch,
		},
		"invalid instance type returns error": {
			instanceType: "bogus.instance.search",
			expectErr:    true,
		},
	}
	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			instanceType, err := getOpensearchInstanceTypeEnum(test.instanceType)
			if test.expectErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			if *instanceType != test.expected {
				t.Errorf("expected %q, got %q", test.expected, *instanceType)
			}
		})
	}
}

func TestIsInvalidTypeException(t *testing.T) {
	isInvalidType := isInvalidTypeException(&opensearchTypes.InvalidTypeException{})
	if !isInvalidType {
		t.Fatal("expected isInvalidTypeException() to return true")
	}
}

func TestPrepareUpdateDomainConfigInput(t *testing.T) {
	testCases := map[string]struct {
		esInstance     *ElasticsearchInstance
		expectedParams *opensearch.UpdateDomainConfigInput
	}{
		"no ebs options": {
			esInstance: &ElasticsearchInstance{
				Domain: "fake-domain",
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName:      aws.String("fake-domain"),
				AdvancedOptions: map[string]string{},
			},
		},
		"update volume type": {
			esInstance: &ElasticsearchInstance{
				Domain:     "fake-domain",
				VolumeType: "gp3",
				VolumeSize: 15,
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName:      aws.String("fake-domain"),
				AdvancedOptions: map[string]string{},
				EBSOptions: &opensearchTypes.EBSOptions{
					EBSEnabled: aws.Bool(true),
					VolumeType: opensearchTypes.VolumeTypeGp3,
					VolumeSize: aws.Int32(15),
				},
			},
		},
		"resize volume up to the max": {
			esInstance: &ElasticsearchInstance{
				Domain:     "fake-domain",
				VolumeType: "gp3",
				VolumeSize: 100,
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName:      aws.String("fake-domain"),
				AdvancedOptions: map[string]string{},
				EBSOptions: &opensearchTypes.EBSOptions{
					EBSEnabled: aws.Bool(true),
					VolumeType: opensearchTypes.VolumeTypeGp3,
					VolumeSize: aws.Int32(100),
				},
			},
		},
		"set field cache data size": {
			esInstance: &ElasticsearchInstance{
				Domain:                    "fake-domain",
				IndicesFieldDataCacheSize: "1000",
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName: aws.String("fake-domain"),
				AdvancedOptions: map[string]string{
					"indices.fielddata.cache.size": "1000",
				},
			},
		},
		"set max clause count": {
			esInstance: &ElasticsearchInstance{
				Domain:                         "fake-domain",
				IndicesQueryBoolMaxClauseCount: "5000",
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName: aws.String("fake-domain"),
				AdvancedOptions: map[string]string{
					"indices.query.bool.max_clause_count": "5000",
				},
			},
		},
		"enable search slow logs": {
			esInstance: &ElasticsearchInstance{
				Domain:                 "fake-domain",
				SearchSlowLogsEnabled:  true,
				SearchSlowLogsGroupARN: "arn:aws-us-gov:logs:us-gov-west-1:123456789012:log-group:/aws/OpenSearchService/domains/fake-domain/search-slow-logs",
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName:      aws.String("fake-domain"),
				AdvancedOptions: map[string]string{},
				LogPublishingOptions: map[string]opensearchTypes.LogPublishingOption{
					"SEARCH_SLOW_LOGS": {
						CloudWatchLogsLogGroupArn: aws.String("arn:aws-us-gov:logs:us-gov-west-1:123456789012:log-group:/aws/OpenSearchService/domains/fake-domain/search-slow-logs"),
						Enabled:                   aws.Bool(true),
					},
				},
			},
		},
		"disable a previously enabled log type": {
			esInstance: &ElasticsearchInstance{
				Domain:                 "fake-domain",
				SearchSlowLogsEnabled:  false,
				SearchSlowLogsGroupARN: "arn:aws-us-gov:logs:us-gov-west-1:123456789012:log-group:/aws/OpenSearchService/domains/fake-domain/search-slow-logs",
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName:      aws.String("fake-domain"),
				AdvancedOptions: map[string]string{},
				LogPublishingOptions: map[string]opensearchTypes.LogPublishingOption{
					"SEARCH_SLOW_LOGS": {
						CloudWatchLogsLogGroupArn: aws.String("arn:aws-us-gov:logs:us-gov-west-1:123456789012:log-group:/aws/OpenSearchService/domains/fake-domain/search-slow-logs"),
						Enabled:                   aws.Bool(false),
					},
				},
			},
		},
		"enabling audit asserts FGAC": {
			esInstance: &ElasticsearchInstance{
				Domain:                  "fake-domain",
				AuditLogsEnabled:        true,
				AdvancedSecurityEnabled: true,
				AuditRestConfigApplied:  false,
				IamUserARN:              "arn:aws-us-gov:iam::123456789012:user/fake-domain",
				AuditLogsGroupARN:       "arn:aws-us-gov:logs:us-gov-west-1:123456789012:log-group:/aws/OpenSearchService/domains/fake-domain/audit-logs",
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName:      aws.String("fake-domain"),
				AdvancedOptions: map[string]string{},
				LogPublishingOptions: map[string]opensearchTypes.LogPublishingOption{
					"AUDIT_LOGS": {
						CloudWatchLogsLogGroupArn: aws.String("arn:aws-us-gov:logs:us-gov-west-1:123456789012:log-group:/aws/OpenSearchService/domains/fake-domain/audit-logs"),
						Enabled:                   aws.Bool(true),
					},
				},
				AdvancedSecurityOptions: &opensearchTypes.AdvancedSecurityOptionsInput{
					Enabled:                     aws.Bool(true),
					InternalUserDatabaseEnabled: aws.Bool(false),
					MasterUserOptions: &opensearchTypes.MasterUserOptions{
						MasterUserARN: aws.String("arn:aws-us-gov:iam::123456789012:user/fake-domain"),
					},
				},
			},
		},
		"audit already configured does not re-assert FGAC on future modify": {
			esInstance: &ElasticsearchInstance{
				Domain:                  "fake-domain",
				AuditLogsEnabled:        true,
				AdvancedSecurityEnabled: true,
				AuditRestConfigApplied:  true,
				IamUserARN:              "arn:aws-us-gov:iam::123456789012:user/fake-domain",
				AuditLogsGroupARN:       "arn:aws-us-gov:logs:us-gov-west-1:123456789012:log-group:/aws/OpenSearchService/domains/fake-domain/audit-logs",
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName:      aws.String("fake-domain"),
				AdvancedOptions: map[string]string{},
				LogPublishingOptions: map[string]opensearchTypes.LogPublishingOption{
					"AUDIT_LOGS": {
						CloudWatchLogsLogGroupArn: aws.String("arn:aws-us-gov:logs:us-gov-west-1:123456789012:log-group:/aws/OpenSearchService/domains/fake-domain/audit-logs"),
						Enabled:                   aws.Bool(true),
					},
				},
			},
		},
		"scaling up to a highly-available plan grows the data-node count": {
			esInstance: &ElasticsearchInstance{
				Domain:             "fake-domain",
				InstanceType:       "r7g.medium.search",
				DataCount:          4,
				MasterEnabled:      true,
				MasterCount:        3,
				MasterInstanceType: "m7g.large.search",
			},
			expectedParams: &opensearch.UpdateDomainConfigInput{
				DomainName:      aws.String("fake-domain"),
				AdvancedOptions: map[string]string{},
				ClusterConfig: &opensearchTypes.ClusterConfig{
					InstanceType:  opensearchTypes.OpenSearchPartitionInstanceType("r7g.medium.search"),
					InstanceCount: aws.Int32(4),
					// Zone awareness stays enabled with the same two-AZ count the
					// domain was created with; only the node count changes, so no
					// subnet change is requested.
					ZoneAwarenessEnabled: aws.Bool(true),
					ZoneAwarenessConfig: &opensearchTypes.ZoneAwarenessConfig{
						AvailabilityZoneCount: aws.Int32(2),
					},
					DedicatedMasterEnabled: aws.Bool(true),
					DedicatedMasterCount:   aws.Int32(3),
					DedicatedMasterType:    opensearchTypes.OpenSearchPartitionInstanceType("m7g.large.search"),
				},
			},
		},
	}
	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			params, err := prepareUpdateDomainConfigInput(test.esInstance)
			if err != nil {
				t.Fatal(err)
			}
			if diff := deep.Equal(params, test.expectedParams); diff != nil {
				t.Error(diff)
			}
		})
	}
}

func domainStatus(processing bool, upgradeProcessing bool, engineVersion string) *opensearch.DescribeDomainOutput {
	return &opensearch.DescribeDomainOutput{
		DomainStatus: &opensearchTypes.DomainStatus{
			ARN: aws.String("test-arn"),
			ClusterConfig: &opensearchTypes.ClusterConfig{
				DedicatedMasterEnabled: aws.Bool(false),
			},
			DomainId:          aws.String("test-id"),
			DomainName:        aws.String(("test-domain")),
			Created:           aws.Bool(true),
			Processing:        aws.Bool(processing),
			UpgradeProcessing: aws.Bool(upgradeProcessing),
			EngineVersion:     aws.String(engineVersion),
		},
	}
}

func TestCheckElasticsearchStatus(t *testing.T) {
	testCases := map[string]struct {
		instance                         *ElasticsearchInstance
		describeDomainResults            []*opensearch.DescribeDomainOutput
		expectedState                    base.InstanceState
		expectedVersionUpgradeInProgress bool
		expectedESVersion                string
		expectedTargetESVersion          string
	}{
		"UpgradeProcessing true keeps status as in progress": {
			instance: &ElasticsearchInstance{
				Instance:                   base.Instance{State: base.InstanceInProgress},
				Domain:                     "test-domain",
				ElasticsearchVersion:       "OpenSearch_2.19",
				TargetElasticsearchVersion: "OpenSearch_3.7",
			},
			describeDomainResults:            []*opensearch.DescribeDomainOutput{domainStatus(false, true, "OpenSearch_2.19")},
			expectedState:                    base.InstanceInProgress,
			expectedVersionUpgradeInProgress: true,
			expectedESVersion:                "OpenSearch_2.19",
			expectedTargetESVersion:          "OpenSearch_3.7",
		},
		"upgrade done and EngineVersion matches target": {
			instance: &ElasticsearchInstance{
				Instance:                   base.Instance{State: base.InstanceInProgress},
				Domain:                     "test-domain",
				ElasticsearchVersion:       "OpenSearch_2.19",
				TargetElasticsearchVersion: "OpenSearch_3.7",
			},
			describeDomainResults:            []*opensearch.DescribeDomainOutput{domainStatus(false, false, "OpenSearch_3.7")},
			expectedState:                    base.InstanceReady,
			expectedVersionUpgradeInProgress: false,
			expectedESVersion:                "OpenSearch_3.7",
			expectedTargetESVersion:          "",
		},
		"upgrade done but old EngineVersion reports failed and leaves versions unchanged": {
			instance: &ElasticsearchInstance{
				Instance:                   base.Instance{State: base.InstanceInProgress},
				Domain:                     "test-domain",
				ElasticsearchVersion:       "OpenSearch_2.19",
				TargetElasticsearchVersion: "OpenSearch_3.7",
			},
			describeDomainResults:            []*opensearch.DescribeDomainOutput{domainStatus(false, false, "OpenSearch_2.19")},
			expectedState:                    base.InstanceNotModified,
			expectedVersionUpgradeInProgress: false,
			expectedESVersion:                "OpenSearch_2.19",
			expectedTargetESVersion:          "",
		},
		"Processing false and UpgradeProcessing false returns ready": {
			instance: &ElasticsearchInstance{
				Instance:             base.Instance{State: base.InstanceInProgress},
				Domain:               "test-domain",
				ElasticsearchVersion: "OpenSearch_2.19",
			},
			describeDomainResults:            []*opensearch.DescribeDomainOutput{domainStatus(false, false, "OpenSearch_2.19")},
			expectedState:                    base.InstanceReady,
			expectedVersionUpgradeInProgress: false,
			expectedESVersion:                "OpenSearch_2.19",
			expectedTargetESVersion:          "",
		},
		"Processing true keeps status as in progress": {
			instance: &ElasticsearchInstance{
				Instance:             base.Instance{State: base.InstanceInProgress},
				Domain:               "test-domain",
				ElasticsearchVersion: "OpenSearch_2.19",
			},
			describeDomainResults:            []*opensearch.DescribeDomainOutput{domainStatus(true, false, "OpenSearch_2.19")},
			expectedState:                    base.InstanceInProgress,
			expectedVersionUpgradeInProgress: false,
			expectedESVersion:                "OpenSearch_2.19",
		},
		"nil Processing and UpgradeProcessing returns ready": {
			instance: &ElasticsearchInstance{
				Instance:             base.Instance{State: base.InstanceInProgress},
				Domain:               "test-domain",
				ElasticsearchVersion: "OpenSearch_2.19",
			},
			describeDomainResults: []*opensearch.DescribeDomainOutput{{
				DomainStatus: &opensearchTypes.DomainStatus{
					Created: aws.Bool(true),
					ClusterConfig: &opensearchTypes.ClusterConfig{
						DedicatedMasterEnabled: aws.Bool(false),
					},
				},
			}},
			expectedState:                    base.InstanceReady,
			expectedVersionUpgradeInProgress: false,
			expectedESVersion:                "OpenSearch_2.19",
		},
		"upgrade done and manager instance type matches target": {
			instance: &ElasticsearchInstance{
				Instance:           base.Instance{State: base.InstanceInProgress},
				Domain:             "test-domain",
				MasterEnabled:      true,
				MasterInstanceType: string(opensearchTypes.OpenSearchPartitionInstanceTypeC42xlargeSearch),
			},
			describeDomainResults: []*opensearch.DescribeDomainOutput{
				{
					DomainStatus: &opensearchTypes.DomainStatus{
						Created: aws.Bool(true),
						ClusterConfig: &opensearchTypes.ClusterConfig{
							DedicatedMasterEnabled: aws.Bool(true),
							DedicatedMasterType:    opensearchTypes.OpenSearchPartitionInstanceTypeC42xlargeSearch,
						},
					},
				},
			},
			expectedState:                    base.InstanceReady,
			expectedVersionUpgradeInProgress: false,
		},
		"upgrade done and manager instance type does not match target": {
			instance: &ElasticsearchInstance{
				Instance:           base.Instance{State: base.InstanceInProgress},
				Domain:             "test-domain",
				MasterEnabled:      true,
				MasterInstanceType: string(opensearchTypes.OpenSearchPartitionInstanceTypeC42xlargeSearch),
			},
			describeDomainResults: []*opensearch.DescribeDomainOutput{
				{
					DomainStatus: &opensearchTypes.DomainStatus{
						Created: aws.Bool(true),
						ClusterConfig: &opensearchTypes.ClusterConfig{
							DedicatedMasterEnabled: aws.Bool(true),
							DedicatedMasterType:    opensearchTypes.OpenSearchPartitionInstanceTypeC48xlargeSearch,
						},
					},
				},
			},
			expectedState:                    base.InstanceNotModified,
			expectedVersionUpgradeInProgress: false,
		},
	}
	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			mock := &mockOpensearchClient{
				describeDomainResults: test.describeDomainResults,
			}
			adapter := &dedicatedElasticsearchAdapter{
				ctx:        context.Background(),
				opensearch: mock,
				logger:     slog.New(&testutil.MockLogHandler{}),
			}
			state, err := adapter.checkElasticsearchStatus(test.instance)
			if err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			if state != test.expectedState {
				t.Errorf("expected state %v, got %v", test.expectedState, state)
			}
			if test.instance.versionUpgradeInProgress() != test.expectedVersionUpgradeInProgress {
				t.Errorf("expected versionUpgradeInProgress()=%v, got %v", test.expectedVersionUpgradeInProgress, test.instance.versionUpgradeInProgress())
			}
			if test.expectedESVersion != "" && test.instance.ElasticsearchVersion != test.expectedESVersion {
				t.Errorf("expected ElasticsearchVersion=%q, got %q", test.expectedESVersion, test.instance.ElasticsearchVersion)
			}
			if test.instance.TargetElasticsearchVersion != test.expectedTargetESVersion {
				t.Errorf("expected TargetElasticsearchVersion=%q, got %q", test.expectedTargetESVersion, test.instance.TargetElasticsearchVersion)
			}
		})
	}
}

func TestModifyElasticsearch(t *testing.T) {
	testCases := map[string]struct {
		instance            *ElasticsearchInstance
		upgradeDomainErr    error
		expectUpgradeCalled bool
		expectErr           bool
		expectedState       base.InstanceState
	}{
		"version upgrae calls UpgradeDomain": {
			instance: &ElasticsearchInstance{
				Domain:                     "test-domain",
				ElasticsearchVersion:       "OpenSearch_2.19",
				TargetElasticsearchVersion: "OpenSearch_3.7",
			},
			expectUpgradeCalled: true,
			expectedState:       base.InstanceInProgress,
		},
		"UpgradeDomain error returns InstanceNotModified": {
			instance: &ElasticsearchInstance{
				Domain:                     "test-domain",
				ElasticsearchVersion:       "OpenSearch_2.19",
				TargetElasticsearchVersion: "OpenSearch_3.7",
			},
			upgradeDomainErr:    errors.New("upgrade failed"),
			expectUpgradeCalled: true,
			expectErr:           true,
			expectedState:       base.InstanceNotModified,
		},
		"non-version modify calls UpdateDomainConfig": {
			instance: &ElasticsearchInstance{
				Domain: "test-domain",
			},
			expectUpgradeCalled: false,
			expectedState:       base.InstanceInProgress,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			mock := &mockOpensearchClient{upgradeDomainErr: test.upgradeDomainErr}
			adapter := &dedicatedElasticsearchAdapter{
				ctx:        context.Background(),
				opensearch: mock,
				logger:     slog.New(&testutil.MockLogHandler{}),
			}

			state, err := adapter.modifyElasticsearch(test.instance)
			if test.expectErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !test.expectErr && err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			if state != test.expectedState {
				t.Errorf("expected state %v, got %v", test.expectedState, state)
			}
			upgradeCalled := mock.upgradeDomainInput != nil
			if upgradeCalled != test.expectUpgradeCalled {
				t.Errorf("UpgradeDomain called=%v, want=%v", upgradeCalled, test.expectUpgradeCalled)
			}
			if test.expectUpgradeCalled && mock.upgradeDomainInput != nil {
				if diff := deep.Equal(mock.upgradeDomainInput, &opensearch.UpgradeDomainInput{
					DomainName:    aws.String(test.instance.Domain),
					TargetVersion: aws.String(test.instance.TargetElasticsearchVersion),
				}); diff != nil {
					t.Error(diff)
				}
			}
		})
	}
}

func TestCheckCompatibleVersions(t *testing.T) {
	testCases := map[string]struct {
		targetVersion      string
		compatibleVersions []opensearchTypes.CompatibleVersionsMap
		apiErr             error
		expectErr          bool
		errContains        string
	}{
		"target in compatible list succeeds": {
			targetVersion: "OpenSearch_3.7",
			compatibleVersions: []opensearchTypes.CompatibleVersionsMap{
				{SourceVersion: aws.String("OpenSearch_2.19"), TargetVersions: []string{"OpenSearch_3.7"}},
			},
		},
		"target not in compatible list returns error with valid options": {
			targetVersion: "OpenSearch_3.0",
			compatibleVersions: []opensearchTypes.CompatibleVersionsMap{
				{SourceVersion: aws.String("OpenSearch_2.19"), TargetVersions: []string{"OpenSearch_3.7"}},
			},
			expectErr:   true,
			errContains: "OpenSearch_3.7",
		},
		"no compatible paths returns error": {
			targetVersion:      "OpenSearch_3.7",
			compatibleVersions: []opensearchTypes.CompatibleVersionsMap{},
			expectErr:          true,
			errContains:        "no upgrade paths are available",
		},
		"AWS API error is returned": {
			targetVersion: "OpenSearch_3.7",
			apiErr:        errors.New("AWS error"),
			expectErr:     true,
			errContains:   "AWS error",
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			mock := &mockOpensearchClient{
				compatibleVersions:    test.compatibleVersions,
				compatibleVersionsErr: test.apiErr,
			}
			adapter := &dedicatedElasticsearchAdapter{
				ctx:        context.Background(),
				opensearch: mock,
				logger:     slog.New(&testutil.MockLogHandler{}),
			}

			err := adapter.checkCompatibleVersions("test-domain", test.targetVersion)
			if test.expectErr && err == nil {
				t.Fatal("expected error, got nil")
			}
			if !test.expectErr && err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			if test.errContains != "" && err != nil && !strings.Contains(err.Error(), test.errContains) {
				t.Errorf("expected error containing %q, got %q", test.errContains, err.Error())
			}
		})
	}
}
