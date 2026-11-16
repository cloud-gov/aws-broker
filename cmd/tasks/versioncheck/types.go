// Package versioncheck compares the database/cache/search engine versions
// pinned in catalog.yml against what AWS currently reports as available,
// across RDS (postgres/mysql/oracle-se2), ElastiCache (Valkey/Redis), and
// OpenSearch. It is a read-only reporting tool: it never modifies any AWS
// resource or catalog file, and a plan being out of date is reported as a
// finding, not returned as an error.
package versioncheck

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/elasticache"
	"github.com/aws/aws-sdk-go-v2/service/opensearch"
	"github.com/aws/aws-sdk-go-v2/service/rds"
)

// RDSClientInterface is the subset of the RDS SDK client this package needs.
type RDSClientInterface interface {
	DescribeDBEngineVersions(ctx context.Context, params *rds.DescribeDBEngineVersionsInput, optFns ...func(*rds.Options)) (*rds.DescribeDBEngineVersionsOutput, error)
}

// ElasticacheClientInterface is the subset of the ElastiCache SDK client this package needs.
type ElasticacheClientInterface interface {
	DescribeCacheEngineVersions(ctx context.Context, params *elasticache.DescribeCacheEngineVersionsInput, optFns ...func(*elasticache.Options)) (*elasticache.DescribeCacheEngineVersionsOutput, error)
}

// OpensearchClientInterface is the subset of the OpenSearch SDK client this package needs.
type OpensearchClientInterface interface {
	ListVersions(ctx context.Context, params *opensearch.ListVersionsInput, optFns ...func(*opensearch.Options)) (*opensearch.ListVersionsOutput, error)
}
