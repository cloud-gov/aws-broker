package elasticsearch

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	iamTypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	opensearchTypes "github.com/aws/aws-sdk-go-v2/service/opensearch/types"
	"github.com/cloud-gov/aws-broker/awsiam"
	"github.com/cloud-gov/aws-broker/base"
	"github.com/cloud-gov/aws-broker/helpers"

	"github.com/cloud-gov/aws-broker/catalog"
	"github.com/cloud-gov/aws-broker/config"
)

// ElasticsearchInstance represents the information of an Elasticsearch Service instance.
type ElasticsearchInstance struct {
	base.Instance

	Description string `sql:"size(255)"`

	AccessKey                      string `sql:"size(255)"`
	SecretKey                      string `sql:"size(255)"`
	IamPolicy                      string `sql:"size(255)"`
	IamPolicyARN                   string `sql:"size(255)"`
	AccessControlPolicy            string `sql:"size(255)"`
	ElasticsearchVersion           string `sql:"size(255)"`
	TargetElasticsearchVersion     string `sql:"size(255)"`
	MasterCount                    int    `sql:"size(255)"`
	DataCount                      int    `sql:"size(255)"`
	InstanceType                   string `sql:"size(255)"`
	MasterInstanceType             string `sql:"size(255)"`
	VolumeSize                     int    `sql:"size(255)"`
	VolumeType                     string `sql:"size(255)"`
	MasterEnabled                  bool   `sql:"size(255)"`
	NodeToNodeEncryption           bool   `sql:"size(255)"`
	EncryptAtRest                  bool   `sql:"size(255)"`
	AutomatedSnapshotStartHour     int    `sql:"size(255)"`
	Bucket                         string `sql:"size(255)"`
	BrokerSnapshotsEnabled         bool   `sql:"size(255)"`
	SnapshotARN                    string `sql:"size(255)"`
	SnapshotPolicyARN              string `sql:"size(255)"`
	SnapshotPath                   string `sql:"size(255)"`
	IamPassRolePolicyARN           string `sql:"size(255)"`
	IndicesFieldDataCacheSize      string `sql:"size(255)"`
	IndicesQueryBoolMaxClauseCount string `sql:"size(255)"`

	Domain string `sql:"size(255)"`
	ARN    string `sql:"size(255)"`

	Tags         map[string]string `gorm:"-"`
	SubnetID1AZ1 string            `gorm:"-"`
	SubnetID2AZ2 string            `gorm:"-"`
	SubnetID3AZ1 string            `gorm:"-"`
	SubnetID4AZ2 string            `gorm:"-"`
	SecGroup     string            `gorm:"-"`

	SearchSlowLogsGroupARN string `sql:"size(2048)"`
	IndexSlowLogsGroupARN  string `sql:"size(2048)"`
	ErrorLogsGroupARN      string `sql:"size(2048)"`
	AuditLogsGroupARN      string `sql:"size(2048)"`

	// Cloudwatch log publishing toggles
	SearchSlowLogsEnabled bool `sql:"size(255)"`
	IndexSlowLogsEnabled  bool `sql:"size(255)"`
	ErrorLogsEnabled      bool `sql:"size(255)"`
	AuditLogsEnabled      bool `sql:"size(255)"`

	// AdvancedSecurityEnabled is for FGAC which is a prereq for audit logs
	AdvancedSecurityEnabled bool `sql:"size(255)"`

	// AuditRestConfigApplied records that the one-time OpenSearch security REST call that
	// turns on audit logging has succeeded
	AuditRestConfigApplied bool `sql:"size(255)"`

	IamUserARN string `sql:"size(2048)"`

	Protocol string `gorm:"-"`
}

func (i *ElasticsearchInstance) getCredentials() (map[string]string, error) {
	var credentials map[string]string

	if i.Protocol == "" {
		i.Protocol = "https"
	}
	uri := fmt.Sprintf("%s://%s", i.Protocol, i.Host)

	if i.Port != 0 {
		uri = fmt.Sprintf("%s:%d", uri, i.Port)
	}

	if len(i.Bucket) > 0 {
		credentials = map[string]string{
			"uri":                           uri,
			"access_key":                    i.AccessKey,
			"secret_key":                    i.SecretKey,
			"host":                          i.Host,
			"current_elasticsearch_version": i.ElasticsearchVersion,
			"bucket":                        i.Bucket,
			"snapshotRoleARN":               i.SnapshotARN,
		}
	} else {
		credentials = map[string]string{
			"uri":                           uri,
			"access_key":                    i.AccessKey,
			"secret_key":                    i.SecretKey,
			"host":                          i.Host,
			"current_elasticsearch_version": i.ElasticsearchVersion,
		}
	}
	return credentials, nil
}

func (i *ElasticsearchInstance) setBucket(bucket string) error {
	i.Bucket = bucket

	return nil
}

func (i *ElasticsearchInstance) init(
	uuid string,
	orgGUID string,
	spaceGUID string,
	serviceID string,
	plan catalog.ElasticsearchPlan,
	options ElasticsearchOptions,
	s *config.Settings,
	tags map[string]string,
) error {
	i.Uuid = uuid
	i.ServiceID = serviceID
	i.PlanID = plan.ID
	i.OrganizationGUID = orgGUID
	i.SpaceGUID = spaceGUID

	i.Description = plan.Description

	i.Domain = "cg-broker-" + s.DbShorthandPrefix + "-" + strings.ToLower(helpers.RandStr(9))

	i.MasterCount, _ = strconv.Atoi(plan.MasterCount)
	i.DataCount, _ = strconv.Atoi(plan.DataCount)
	i.InstanceType = plan.InstanceType
	i.MasterInstanceType = plan.MasterInstanceType
	i.VolumeSize, _ = strconv.Atoi(plan.VolumeSize)
	i.VolumeType = plan.VolumeType
	i.MasterEnabled = plan.MasterEnabled
	i.NodeToNodeEncryption = plan.NodeToNodeEncryption
	i.EncryptAtRest = plan.EncryptAtRest
	i.AutomatedSnapshotStartHour, _ = strconv.Atoi(plan.AutomatedSnapshotStartHour)
	i.SecGroup = plan.SecurityGroup
	i.SubnetID1AZ1 = plan.SubnetID1AZ1
	i.SubnetID2AZ2 = plan.SubnetID2AZ2
	i.SubnetID3AZ1 = plan.SubnetID3AZ1
	i.SubnetID4AZ2 = plan.SubnetID4AZ2
	i.IndicesFieldDataCacheSize = options.AdvancedOptions.IndicesFieldDataCacheSize
	i.IndicesQueryBoolMaxClauseCount = options.AdvancedOptions.IndicesQueryBoolMaxClauseCount
	i.SnapshotPath = "/" + i.OrganizationGUID + "/" + i.SpaceGUID + "/" + i.ServiceID + "/" + i.Uuid
	i.BrokerSnapshotsEnabled = false
	if options.ElasticsearchVersion != "" {
		i.ElasticsearchVersion = options.ElasticsearchVersion
	} else {
		// Default to the version provided by the plan chosen in catalog.
		i.ElasticsearchVersion = plan.ElasticsearchVersion
	}
	i.applyLogOptions(options.LogPublishing)
	i.setTags(plan, tags)

	return nil
}

func (i *ElasticsearchInstance) update(
	options ElasticsearchOptions,
) error {
	if options.ElasticsearchVersion != "" && options.ElasticsearchVersion != i.ElasticsearchVersion {
		i.TargetElasticsearchVersion = options.ElasticsearchVersion
	}

	if options.VolumeType != nil && *options.VolumeType != i.VolumeType {
		i.VolumeType = *options.VolumeType
	}

	if options.VolumeSize != nil {
		// Reject shrinking the volume; AWS EBS volumes attached to an
		// OpenSearch domain cannot be shrunk in place.
		if *options.VolumeSize < i.VolumeSize {
			return fmt.Errorf("cannot decrease the size of an existing instance's storage; requested %d GiB is less than the current %d GiB", *options.VolumeSize, i.VolumeSize)
		}
		i.VolumeSize = *options.VolumeSize
	}

	i.IndicesFieldDataCacheSize = options.AdvancedOptions.IndicesFieldDataCacheSize
	i.IndicesQueryBoolMaxClauseCount = options.AdvancedOptions.IndicesQueryBoolMaxClauseCount
	i.applyLogOptions(options.LogPublishing)
	return nil
}

func (i *ElasticsearchInstance) versionUpgradeInProgress() bool {
	return i.TargetElasticsearchVersion != ""
}

// applyPlan applies the sizing and identity fields of a new plan to the instance
// during a plan change (upgrade). It intentionally does NOT change subnet
// topology; the broker only permits plan changes between multi-node plans, which
// all use the same two subnets, so the AZ/subnet layout is unchanged even when the
// data-node count grows.
func (i *ElasticsearchInstance) applyPlan(plan catalog.ElasticsearchPlan) {
	i.PlanID = plan.ID
	i.Description = plan.Description
	i.MasterCount, _ = strconv.Atoi(plan.MasterCount)
	i.DataCount, _ = strconv.Atoi(plan.DataCount)
	i.InstanceType = plan.InstanceType
	i.MasterInstanceType = plan.MasterInstanceType
	i.MasterEnabled = plan.MasterEnabled
	i.VolumeType = plan.VolumeType
	if newVolumeSize, err := strconv.Atoi(plan.VolumeSize); err == nil && newVolumeSize > i.VolumeSize {
		// Volume size can only grow on an existing domain.
		i.VolumeSize = newVolumeSize
	}
}

func (i *ElasticsearchInstance) setTags(
	plan catalog.ElasticsearchPlan,
	tags map[string]string,
) {
	i.Tags = plan.Tags

	for k, v := range tags {
		i.Tags[k] = v
	}
}

func (i *ElasticsearchInstance) brokerSnapshotsAreEnabled() bool {
	return i.BrokerSnapshotsEnabled
}

func (i *ElasticsearchInstance) enableBrokerSnapshots(
	ctx context.Context,
	iam awsiam.IAMClientInterface,
	settings *config.Settings,
	iamTags []iamTypes.Tag,
	logger *slog.Logger,
) error {
	if i.SnapshotPath == "" {
		i.SnapshotPath = "/" + i.OrganizationGUID + "/" + i.SpaceGUID + "/" + i.ServiceID + "/" + i.Uuid
	}

	err := createUpdateBucketRolesAndPolicies(ctx, iam, logger, i, settings.SnapshotsBucketName, i.SnapshotPath, iamTags)
	if err != nil {
		return err
	}

	i.BrokerSnapshotsEnabled = true
	return nil
}

func (i *ElasticsearchInstance) setUserIAMPolicyAttributes(policy string, policyARN string) {
	i.IamPolicy = policy
	i.IamPolicyARN = policyARN
}

func (i *ElasticsearchInstance) setAccessCredentials(accessKey string, secretKey string) {
	i.AccessKey = accessKey
	i.SecretKey = secretKey
}

func (i *ElasticsearchInstance) setDomainProperties(domainStatus *opensearchTypes.DomainStatus) {
	i.Host = domainStatus.Endpoints["vpc"]
	i.ARN = *(domainStatus.ARN)
	i.ElasticsearchVersion = *(domainStatus.EngineVersion)
}

func (i *ElasticsearchInstance) hasDomainProperties() bool {
	return i.Host != "" && i.ARN != "" && i.ElasticsearchVersion != ""
}

func (i *ElasticsearchInstance) getIamUsername() string {
	return i.Domain
}

func (i *ElasticsearchInstance) getSnapshotRoleName() string {
	return fmt.Sprintf("%s-to-s3-SnapshotRole", i.Domain)
}

func (i *ElasticsearchInstance) getSnapshotRolePolicyName() string {
	return fmt.Sprintf("%s-to-S3-RolePolicy", i.Domain)
}

func (i *ElasticsearchInstance) getPassRolePolicyName() string {
	return fmt.Sprintf("%s-to-S3-ESRolePolicy", i.Domain)
}

func (i *ElasticsearchInstance) setIamUserARN(userARN string) {
	i.IamUserARN = userARN
}

func (i *ElasticsearchInstance) getIamUserARN() string {
	return i.IamUserARN
}

func (i *ElasticsearchInstance) upgradesAreSuccessful(domainStatus *opensearchTypes.DomainStatus) bool {
	versionUpdateInProgress := i.versionUpgradeInProgress()
	versionUpdateSuccess := (!versionUpdateInProgress || (versionUpdateInProgress && aws.ToString(domainStatus.EngineVersion) == i.TargetElasticsearchVersion))
	managerInstanceTypeSuccess := (i.MasterInstanceType == "" || (i.MasterInstanceType != "" && i.MasterInstanceType == string(domainStatus.ClusterConfig.DedicatedMasterType)))
	volumeSizeUpdated := (i.VolumeSize == 0 || (i.VolumeSize > 0 && i.VolumeSize == int(*domainStatus.EBSOptions.VolumeSize)))
	managerEnabled := i.MasterEnabled == *domainStatus.ClusterConfig.DedicatedMasterEnabled
	managerCountUpdated := (i.MasterCount == 0 || (i.MasterCount > 0 && i.MasterCount == int(*domainStatus.ClusterConfig.DedicatedMasterCount)))
	instanceTypeUpdated := (i.InstanceType == "" || (i.InstanceType != "" && i.InstanceType == string(domainStatus.ClusterConfig.InstanceType)))
	dataNodeCountUpdated := (i.DataCount == 0 || (i.DataCount > 0 && i.DataCount == int(*domainStatus.ClusterConfig.InstanceCount)))
	return versionUpdateSuccess &&
		managerInstanceTypeSuccess &&
		volumeSizeUpdated &&
		managerEnabled &&
		managerCountUpdated &&
		instanceTypeUpdated &&
		dataNodeCountUpdated
}

func (i *ElasticsearchInstance) updateElasticsearchVersionFromTarget() {
	i.ElasticsearchVersion = i.TargetElasticsearchVersion
	i.TargetElasticsearchVersion = ""
}
