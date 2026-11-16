package versioncheck

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/elasticache"
	elasticacheTypes "github.com/aws/aws-sdk-go-v2/service/elasticache/types"

	"code.cloudfoundry.org/brokerapi/v13/domain"
	"github.com/cloud-gov/aws-broker/catalog"
)

type mockElasticacheClient struct {
	outputsByCall []*elasticache.DescribeCacheEngineVersionsOutput
	err           error
	calls         []*elasticache.DescribeCacheEngineVersionsInput
}

func (m *mockElasticacheClient) DescribeCacheEngineVersions(ctx context.Context, params *elasticache.DescribeCacheEngineVersionsInput, optFns ...func(*elasticache.Options)) (*elasticache.DescribeCacheEngineVersionsOutput, error) {
	m.calls = append(m.calls, params)
	if m.err != nil {
		return nil, m.err
	}
	idx := len(m.calls) - 1
	if idx >= len(m.outputsByCall) {
		return &elasticache.DescribeCacheEngineVersionsOutput{}, nil
	}
	return m.outputsByCall[idx], nil
}

func cacheEngineVersion(v string) elasticacheTypes.CacheEngineVersion {
	return elasticacheTypes.CacheEngineVersion{EngineVersion: aws.String(v)}
}

func TestListAvailableElasticacheEngineVersions(t *testing.T) {
	t.Run("returns all reported versions", func(t *testing.T) {
		client := &mockElasticacheClient{
			outputsByCall: []*elasticache.DescribeCacheEngineVersionsOutput{
				{
					CacheEngineVersions: []elasticacheTypes.CacheEngineVersion{
						cacheEngineVersion("8.2"),
						cacheEngineVersion("9.1"),
					},
				},
			},
		}

		versions, err := listAvailableElasticacheEngineVersions(client, "valkey")
		if err != nil {
			t.Fatal(err)
		}
		if len(versions) != 2 {
			t.Fatalf("expected 2 versions, got %d: %v", len(versions), versions)
		}
		if client.calls[0].Engine == nil || *client.calls[0].Engine != "valkey" {
			t.Fatalf("expected request Engine to be valkey, got %v", client.calls[0].Engine)
		}
	})

	t.Run("paginates via Marker", func(t *testing.T) {
		client := &mockElasticacheClient{
			outputsByCall: []*elasticache.DescribeCacheEngineVersionsOutput{
				{
					CacheEngineVersions: []elasticacheTypes.CacheEngineVersion{cacheEngineVersion("7.0")},
					Marker:              aws.String("page-2"),
				},
				{
					CacheEngineVersions: []elasticacheTypes.CacheEngineVersion{cacheEngineVersion("7.1")},
				},
			},
		}

		versions, err := listAvailableElasticacheEngineVersions(client, "redis")
		if err != nil {
			t.Fatal(err)
		}
		if len(versions) != 2 {
			t.Fatalf("expected 2 versions across 2 pages, got %d: %v", len(versions), versions)
		}
		if len(client.calls) != 2 {
			t.Fatalf("expected 2 calls, got %d", len(client.calls))
		}
	})

	t.Run("surfaces API errors", func(t *testing.T) {
		client := &mockElasticacheClient{err: errors.New("boom")}
		_, err := listAvailableElasticacheEngineVersions(client, "valkey")
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
	})
}

func TestCheckElasticacheCatalogVersions(t *testing.T) {
	t.Run("flags an out-of-date engineVersion", func(t *testing.T) {
		cat := &catalog.Catalog{
			RedisService: catalog.RedisService{
				RedisPlans: []catalog.RedisPlan{
					{
						ServicePlan:   domain.ServicePlan{ID: "p1"},
						Engine:        "valkey",
						EngineVersion: "8.2",
					},
				},
			},
		}

		client := &mockElasticacheClient{
			outputsByCall: []*elasticache.DescribeCacheEngineVersionsOutput{
				{
					CacheEngineVersions: []elasticacheTypes.CacheEngineVersion{
						cacheEngineVersion("8.2"),
						cacheEngineVersion("8.4"),
					},
				},
			},
		}

		findings, err := CheckElasticacheCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(findings) != 1 {
			t.Fatalf("expected 1 finding, got %d: %+v", len(findings), findings)
		}
		if !findings[0].OutOfDate || findings[0].LatestAvailable != "8.4" {
			t.Fatalf("expected 8.2 to be flagged out of date against 8.4, got %+v", findings[0])
		}
	})

	t.Run("includes approvedEngineVersions for the plan's own engine", func(t *testing.T) {
		cat := &catalog.Catalog{
			RedisService: catalog.RedisService{
				RedisPlans: []catalog.RedisPlan{
					{
						ServicePlan:   domain.ServicePlan{ID: "p1"},
						Engine:        "valkey",
						EngineVersion: "8.2",
						ApprovedEngineVersions: map[string][]string{
							"valkey": {"9.1", "8.2"},
							"redis":  {"7.1", "7.0"},
						},
					},
				},
			},
		}

		client := &mockElasticacheClient{
			outputsByCall: []*elasticache.DescribeCacheEngineVersionsOutput{
				{
					CacheEngineVersions: []elasticacheTypes.CacheEngineVersion{
						cacheEngineVersion("8.2"),
						cacheEngineVersion("9.1"),
					},
				},
			},
		}

		findings, err := CheckElasticacheCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		// engineVersion 8.2 + approvedEngineVersions["valkey"] {9.1, 8.2}
		// deduped => {8.2, 9.1} => 2 findings. The plan's "redis" approved
		// versions are intentionally not checked here: this plan's Engine
		// is valkey, and redis entries belong to a different plan's
		// DescribeCacheEngineVersions(Engine=redis) call.
		if len(findings) != 2 {
			t.Fatalf("expected 2 findings, got %d: %+v", len(findings), findings)
		}
		// Only 1 API call: engine queried once (valkey), not per version.
		if len(client.calls) != 1 {
			t.Fatalf("expected 1 DescribeCacheEngineVersions call, got %d", len(client.calls))
		}
	})

	t.Run("groups by engine, querying each distinct engine once", func(t *testing.T) {
		cat := &catalog.Catalog{
			RedisService: catalog.RedisService{
				RedisPlans: []catalog.RedisPlan{
					{ServicePlan: domain.ServicePlan{ID: "p1"}, Engine: "valkey", EngineVersion: "8.2"},
					{ServicePlan: domain.ServicePlan{ID: "p2"}, Engine: "valkey", EngineVersion: "8.2"},
				},
			},
		}

		client := &mockElasticacheClient{
			outputsByCall: []*elasticache.DescribeCacheEngineVersionsOutput{
				{CacheEngineVersions: []elasticacheTypes.CacheEngineVersion{cacheEngineVersion("8.2")}},
			},
		}

		_, err := CheckElasticacheCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(client.calls) != 1 {
			t.Fatalf("expected exactly 1 call (deduped by engine across 2 plans), got %d", len(client.calls))
		}
	})

	t.Run("propagates API errors", func(t *testing.T) {
		cat := &catalog.Catalog{
			RedisService: catalog.RedisService{
				RedisPlans: []catalog.RedisPlan{
					{ServicePlan: domain.ServicePlan{ID: "p1"}, Engine: "valkey", EngineVersion: "8.2"},
				},
			},
		}
		client := &mockElasticacheClient{err: errors.New("boom")}

		_, err := CheckElasticacheCatalogVersions(cat, client)
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
	})

	t.Run("no plans means no findings and no API calls", func(t *testing.T) {
		cat := &catalog.Catalog{}
		client := &mockElasticacheClient{}

		findings, err := CheckElasticacheCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(findings) != 0 {
			t.Fatalf("expected no findings, got %+v", findings)
		}
		if len(client.calls) != 0 {
			t.Fatalf("expected no API calls, got %d", len(client.calls))
		}
	})
}
