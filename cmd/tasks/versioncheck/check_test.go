package versioncheck

import (
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/elasticache"
	elasticacheTypes "github.com/aws/aws-sdk-go-v2/service/elasticache/types"
	"github.com/aws/aws-sdk-go-v2/service/opensearch"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	rdsTypes "github.com/aws/aws-sdk-go-v2/service/rds/types"

	"code.cloudfoundry.org/brokerapi/v13/domain"
	"github.com/cloud-gov/aws-broker/catalog"
)

func TestRunCatalogVersionCheck(t *testing.T) {
	cat := &catalog.Catalog{
		RdsService: catalog.RDSService{
			RDSPlans: []catalog.RDSPlan{
				{ServicePlan: domain.ServicePlan{ID: "p1"}, DbType: "postgres", DbVersion: "18.3"},
			},
		},
		RedisService: catalog.RedisService{
			RedisPlans: []catalog.RedisPlan{
				{ServicePlan: domain.ServicePlan{ID: "p2"}, Engine: "valkey", EngineVersion: "8.2"},
			},
		},
		ElasticsearchService: catalog.ElasticsearchService{
			ElasticsearchPlans: []catalog.ElasticsearchPlan{
				{ServicePlan: domain.ServicePlan{ID: "p3"}, ElasticsearchVersion: "OpenSearch_3.7"},
			},
		},
	}

	t.Run("checks all three services when all three clients are provided", func(t *testing.T) {
		rdsClient := &mockRDSClient{
			outputsByCall: []*rds.DescribeDBEngineVersionsOutput{
				{DBEngineVersions: []rdsTypes.DBEngineVersion{availableEngineVersion("18.3")}},
			},
		}
		elasticacheClient := &mockElasticacheClient{
			outputsByCall: []*elasticache.DescribeCacheEngineVersionsOutput{
				{CacheEngineVersions: []elasticacheTypes.CacheEngineVersion{cacheEngineVersion("8.2")}},
			},
		}
		opensearchClient := &mockOpensearchClient{
			outputsByCall: []*opensearch.ListVersionsOutput{
				{Versions: []string{"OpenSearch_3.7"}},
			},
		}

		findings, err := RunCatalogVersionCheck(cat, rdsClient, elasticacheClient, opensearchClient)
		if err != nil {
			t.Fatal(err)
		}
		if len(findings) != 3 {
			t.Fatalf("expected 3 findings (1 per service), got %d: %+v", len(findings), findings)
		}

		// Findings must be sorted by Service, then Engine, then Track, so
		// a report renders deterministically run to run.
		for i := 1; i < len(findings); i++ {
			if findings[i-1].Service > findings[i].Service {
				t.Fatalf("findings not sorted by Service: %+v", findings)
			}
		}
	})

	t.Run("nil clients skip that service entirely with no error", func(t *testing.T) {
		rdsClient := &mockRDSClient{
			outputsByCall: []*rds.DescribeDBEngineVersionsOutput{
				{DBEngineVersions: []rdsTypes.DBEngineVersion{availableEngineVersion("18.3")}},
			},
		}

		findings, err := RunCatalogVersionCheck(cat, rdsClient, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(findings) != 1 {
			t.Fatalf("expected 1 finding (RDS only), got %d: %+v", len(findings), findings)
		}
		if findings[0].Service != "rds" {
			t.Fatalf("expected the one finding to be for rds, got %+v", findings[0])
		}
	})

	t.Run("an error from one service's check is returned, not swallowed", func(t *testing.T) {
		rdsClient := &mockRDSClient{err: errors.New("boom")}

		_, err := RunCatalogVersionCheck(cat, rdsClient, nil, nil)
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
	})

	t.Run("all nil clients returns no findings and no error", func(t *testing.T) {
		findings, err := RunCatalogVersionCheck(cat, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(findings) != 0 {
			t.Fatalf("expected no findings, got %+v", findings)
		}
	})
}

func TestFormatReport(t *testing.T) {
	t.Run("empty findings produces a clear message, not a blank report", func(t *testing.T) {
		report := FormatReport(nil)
		if !strings.Contains(report, "no versions found") {
			t.Fatalf("expected an explanatory message for an empty report, got %q", report)
		}
	})

	t.Run("reports both up-to-date and out-of-date findings with a summary count", func(t *testing.T) {
		findings := []Finding{
			{Service: "rds", Engine: "postgres", Track: "18", CatalogVersion: "18.3", LatestAvailable: "18.3", OutOfDate: false},
			{Service: "elasticache", Engine: "valkey", Track: "8", CatalogVersion: "8.2", LatestAvailable: "8.4", OutOfDate: true},
			{Service: "opensearch", Track: "OpenSearch_1", CatalogVersion: "OpenSearch_1.3", OutOfDate: true, Detail: "the track may have been retired"},
		}

		report := FormatReport(findings)

		if !strings.Contains(report, "up to date") {
			t.Errorf("expected report to mention the up-to-date finding, got:\n%s", report)
		}
		if !strings.Contains(report, "OUT OF DATE") {
			t.Errorf("expected report to flag the out-of-date findings, got:\n%s", report)
		}
		if !strings.Contains(report, "retired") {
			t.Errorf("expected report to include the retired-track detail message, got:\n%s", report)
		}
		if !strings.Contains(report, "3 version(s) checked, 2 out of date") {
			t.Errorf("expected a summary line with correct counts, got:\n%s", report)
		}
	})
}
