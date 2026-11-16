package versioncheck

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/service/opensearch"

	"github.com/cloud-gov/aws-broker/catalog"
)

// CheckOpensearchCatalogVersions compares every Elasticsearch/OpenSearch
// plan's elasticsearchVersion and approvedMajorVersions against AWS's
// currently supported OpenSearch/Elasticsearch versions (ListVersions).
// There is only one engine here (no per-plan engine field, unlike RDS and
// ElastiCache), so AWS is only ever queried once regardless of how many
// plans reference versions.
func CheckOpensearchCatalogVersions(cat *catalog.Catalog, client OpensearchClientInterface) ([]Finding, error) {
	var versions []string
	for _, plan := range cat.ElasticsearchService.ElasticsearchPlans {
		if plan.ElasticsearchVersion != "" {
			versions = append(versions, plan.ElasticsearchVersion)
		}
		versions = append(versions, plan.ApprovedMajorVersions...)
	}
	versions = dedupeStrings(versions)
	if len(versions) == 0 {
		return nil, nil
	}

	awsVersions, err := listAvailableOpensearchVersions(client)
	if err != nil {
		return nil, fmt.Errorf("listing available OpenSearch versions: %w", err)
	}

	var findings []Finding
	for _, version := range versions {
		findings = append(findings, buildFinding("opensearch", "", version, awsVersions))
	}
	return findings, nil
}

// listAvailableOpensearchVersions returns every version string AWS
// currently supports (e.g. "OpenSearch_3.7", "OpenSearch_2.19"), paginating
// through ListVersions via its NextToken.
func listAvailableOpensearchVersions(client OpensearchClientInterface) ([]string, error) {
	var versions []string

	input := &opensearch.ListVersionsInput{}

	for {
		output, err := client.ListVersions(context.TODO(), input)
		if err != nil {
			return nil, err
		}

		versions = append(versions, output.Versions...)

		if output.NextToken == nil || *output.NextToken == "" {
			break
		}
		input.NextToken = output.NextToken
	}

	return versions, nil
}
