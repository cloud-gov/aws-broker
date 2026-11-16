package versioncheck

import (
	"fmt"
	"sort"

	"github.com/cloud-gov/aws-broker/catalog"
)

// Finding is one engine-version comparison between what's pinned/approved
// in catalog.yml and what AWS currently reports as the latest available
// version in the same major-version track (see versionTrack). A Finding
// with OutOfDate == false is still returned (not filtered out) so the
// caller's report shows both current and out-of-date trackable versions,
// matching the "status report" intent of this tool.
type Finding struct {
	// Service identifies which AWS service this finding is about: "rds",
	// "elasticache", or "opensearch".
	Service string
	// Engine is the specific engine within Service, e.g. "postgres",
	// "mysql", "oracle-se2" (RDS); "valkey", "redis" (ElastiCache). Empty
	// for OpenSearch, which has no distinct per-plan engine field.
	Engine string
	// Track is the major-version grouping this finding is about (see
	// versionTrack), e.g. "18" or "OpenSearch_2".
	Track string
	// CatalogVersion is the version pinned/approved in catalog.yml within
	// this track.
	CatalogVersion string
	// LatestAvailable is the newest version AWS currently reports within
	// this track. Empty if AWS reports no version in this track at all
	// (which itself is worth flagging: the track may have been retired).
	LatestAvailable string
	// OutOfDate is true when LatestAvailable is newer than CatalogVersion,
	// or when AWS no longer offers any version in this track at all.
	OutOfDate bool
	// Detail is a human-readable explanation, used for the retired-track
	// case where OutOfDate is true but there's no "latest available" to
	// name.
	Detail string
}

// RunCatalogVersionCheck checks every engine version pinned/approved in
// cat against what the corresponding AWS service currently offers. It
// never errors out because a version is out of date -- that's reported as
// Findings, not failures. It returns an error only if an AWS API call
// itself fails (credentials, network, throttling, etc.), since that means
// the report is incomplete and the caller should know not to trust it as
// exhaustive.
//
// Any of the three clients may be nil, in which case that service's checks
// are skipped entirely (useful for running a subset, e.g. from a -service
// flag, consistent with the rest of cmd/tasks).
func RunCatalogVersionCheck(
	cat *catalog.Catalog,
	rdsClient RDSClientInterface,
	elasticacheClient ElasticacheClientInterface,
	opensearchClient OpensearchClientInterface,
) ([]Finding, error) {
	var findings []Finding

	if rdsClient != nil {
		rdsFindings, err := CheckRDSCatalogVersions(cat, rdsClient)
		if err != nil {
			return nil, fmt.Errorf("checking RDS catalog versions: %w", err)
		}
		findings = append(findings, rdsFindings...)
	}

	if elasticacheClient != nil {
		elasticacheFindings, err := CheckElasticacheCatalogVersions(cat, elasticacheClient)
		if err != nil {
			return nil, fmt.Errorf("checking ElastiCache catalog versions: %w", err)
		}
		findings = append(findings, elasticacheFindings...)
	}

	if opensearchClient != nil {
		opensearchFindings, err := CheckOpensearchCatalogVersions(cat, opensearchClient)
		if err != nil {
			return nil, fmt.Errorf("checking OpenSearch catalog versions: %w", err)
		}
		findings = append(findings, opensearchFindings...)
	}

	sort.Slice(findings, func(i, j int) bool {
		if findings[i].Service != findings[j].Service {
			return findings[i].Service < findings[j].Service
		}
		if findings[i].Engine != findings[j].Engine {
			return findings[i].Engine < findings[j].Engine
		}
		return findings[i].Track < findings[j].Track
	})

	return findings, nil
}

// buildFinding compares catalogVersion against the latest version in
// awsVersions sharing catalogVersion's track, producing one Finding.
func buildFinding(service, engine, catalogVersion string, awsVersions []string) Finding {
	track := versionTrack(catalogVersion)
	inTrack := sameTrack(track, awsVersions)
	awsLatest := latest(inTrack)

	finding := Finding{
		Service:        service,
		Engine:         engine,
		Track:          track,
		CatalogVersion: catalogVersion,
	}

	if awsLatest == "" {
		finding.OutOfDate = true
		finding.Detail = fmt.Sprintf("AWS no longer lists any version in the %q track for %s%s; the track may have been retired", track, service, engineSuffix(engine))
		return finding
	}

	finding.LatestAvailable = awsLatest
	finding.OutOfDate = compareVersions(awsLatest, catalogVersion) > 0
	return finding
}

func engineSuffix(engine string) string {
	if engine == "" {
		return ""
	}
	return " engine " + engine
}

// dedupeStrings returns values with duplicates removed, preserving first-seen order.
func dedupeStrings(values []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range values {
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}
