package versioncheck

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/elasticache"

	"github.com/cloud-gov/aws-broker/catalog"
)

// CheckElasticacheCatalogVersions compares every Redis plan's
// engine/engineVersion and approvedEngineVersions against AWS's currently
// available ElastiCache cache engine versions, grouped by plan engine
// (valkey, redis) so each distinct engine used in the catalog is only
// queried once.
func CheckElasticacheCatalogVersions(cat *catalog.Catalog, client ElasticacheClientInterface) ([]Finding, error) {
	versionsByEngine := map[string][]string{}
	for _, plan := range cat.RedisService.RedisPlans {
		if plan.Engine == "" {
			continue
		}
		versionsByEngine[plan.Engine] = append(versionsByEngine[plan.Engine], plan.EngineVersion)
		for _, approved := range plan.ApprovedEngineVersions[plan.Engine] {
			versionsByEngine[plan.Engine] = append(versionsByEngine[plan.Engine], approved)
		}
	}

	var findings []Finding
	for engine, versions := range versionsByEngine {
		versions = dedupeStrings(versions)
		if len(versions) == 0 {
			continue
		}

		awsVersions, err := listAvailableElasticacheEngineVersions(client, engine)
		if err != nil {
			return nil, fmt.Errorf("listing available versions for ElastiCache engine %s: %w", engine, err)
		}

		for _, version := range versions {
			findings = append(findings, buildFinding("elasticache", engine, version, awsVersions))
		}
	}

	return findings, nil
}

// listAvailableElasticacheEngineVersions returns every EngineVersion AWS
// reports for engine, paginating through DescribeCacheEngineVersions via
// its Marker token. Unlike RDS, CacheEngineVersion has no status field to
// filter on -- DescribeCacheEngineVersions only ever returns versions that
// are currently creatable.
func listAvailableElasticacheEngineVersions(client ElasticacheClientInterface, engine string) ([]string, error) {
	var versions []string

	input := &elasticache.DescribeCacheEngineVersionsInput{
		Engine: aws.String(engine),
	}

	for {
		output, err := client.DescribeCacheEngineVersions(context.TODO(), input)
		if err != nil {
			return nil, err
		}

		for _, engineVersion := range output.CacheEngineVersions {
			if engineVersion.EngineVersion == nil {
				continue
			}
			versions = append(versions, *engineVersion.EngineVersion)
		}

		if output.Marker == nil || *output.Marker == "" {
			break
		}
		input.Marker = output.Marker
	}

	return versions, nil
}
