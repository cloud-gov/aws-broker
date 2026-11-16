package versioncheck

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds"

	"github.com/cloud-gov/aws-broker/catalog"
)

// rdsEngineVersionStatusAvailable is the DBEngineVersion.Status value AWS
// uses for a currently-offered (non-deprecated) version. This field is a
// plain string on the AWS SDK type (no typed enum exists for it), so the
// literal is named here rather than left as a bare comparison.
const rdsEngineVersionStatusAvailable = "available"

// CheckRDSCatalogVersions compares every RDS plan's dbType/dbVersion and
// approvedMajorVersions against AWS's currently available DB engine
// versions, grouped by plan dbType so each distinct engine (postgres,
// mysql, oracle-se2, ...) used in the catalog is only queried once.
func CheckRDSCatalogVersions(cat *catalog.Catalog, client RDSClientInterface) ([]Finding, error) {
	// versionsByEngine collects every catalog version (dbVersion, plus
	// every approvedMajorVersions entry) seen per dbType, de-duplicated,
	// so each distinct version is only compared once even though the
	// catalog repeats the same pinned version across many plans via YAML
	// aliases.
	versionsByEngine := map[string][]string{}
	for _, plan := range cat.RdsService.RDSPlans {
		if plan.DbType == "" {
			continue
		}
		versionsByEngine[plan.DbType] = append(versionsByEngine[plan.DbType], plan.DbVersion)
		versionsByEngine[plan.DbType] = append(versionsByEngine[plan.DbType], plan.ApprovedMajorVersions...)
	}

	var findings []Finding
	for engine, versions := range versionsByEngine {
		versions = dedupeStrings(versions)
		if len(versions) == 0 {
			continue
		}

		awsVersions, err := listAvailableRDSEngineVersions(client, engine)
		if err != nil {
			return nil, fmt.Errorf("listing available versions for RDS engine %s: %w", engine, err)
		}

		for _, version := range versions {
			findings = append(findings, buildFinding("rds", engine, version, awsVersions))
		}
	}

	return findings, nil
}

// listAvailableRDSEngineVersions returns every currently-available (not
// deprecated) EngineVersion AWS reports for engine, paginating through
// DescribeDBEngineVersions via its Marker token.
func listAvailableRDSEngineVersions(client RDSClientInterface, engine string) ([]string, error) {
	var versions []string

	input := &rds.DescribeDBEngineVersionsInput{
		Engine: aws.String(engine),
		// Explicitly request only available (non-deprecated) versions; this
		// is already the API default, but stated here so behavior does not
		// silently change if that default is ever flipped.
		IncludeAll: aws.Bool(false),
	}

	for {
		output, err := client.DescribeDBEngineVersions(context.TODO(), input)
		if err != nil {
			return nil, err
		}

		for _, engineVersion := range output.DBEngineVersions {
			if engineVersion.EngineVersion == nil {
				continue
			}
			// Status is "available" or "deprecated"; IncludeAll=false
			// should already exclude deprecated, but a nil/unexpected
			// status is treated as not-available rather than assumed-good,
			// since silently including it could hide a real deprecation.
			if engineVersion.Status != nil && *engineVersion.Status != rdsEngineVersionStatusAvailable {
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
