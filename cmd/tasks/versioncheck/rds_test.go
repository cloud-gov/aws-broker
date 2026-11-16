package versioncheck

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	rdsTypes "github.com/aws/aws-sdk-go-v2/service/rds/types"

	"code.cloudfoundry.org/brokerapi/v13/domain"
	"github.com/cloud-gov/aws-broker/catalog"
)

type mockRDSClient struct {
	// outputsByCall lets a test return a different page per call, keyed by
	// call index, to exercise Marker-based pagination.
	outputsByCall []*rds.DescribeDBEngineVersionsOutput
	err           error
	calls         []*rds.DescribeDBEngineVersionsInput
}

func (m *mockRDSClient) DescribeDBEngineVersions(ctx context.Context, params *rds.DescribeDBEngineVersionsInput, optFns ...func(*rds.Options)) (*rds.DescribeDBEngineVersionsOutput, error) {
	m.calls = append(m.calls, params)
	if m.err != nil {
		return nil, m.err
	}
	idx := len(m.calls) - 1
	if idx >= len(m.outputsByCall) {
		return &rds.DescribeDBEngineVersionsOutput{}, nil
	}
	return m.outputsByCall[idx], nil
}

func availableEngineVersion(v string) rdsTypes.DBEngineVersion {
	return rdsTypes.DBEngineVersion{
		EngineVersion: aws.String(v),
		Status:        aws.String(rdsEngineVersionStatusAvailable),
	}
}

func deprecatedEngineVersion(v string) rdsTypes.DBEngineVersion {
	return rdsTypes.DBEngineVersion{
		EngineVersion: aws.String(v),
		Status:        aws.String("deprecated"),
	}
}

func TestListAvailableRDSEngineVersions(t *testing.T) {
	t.Run("returns only available versions", func(t *testing.T) {
		client := &mockRDSClient{
			outputsByCall: []*rds.DescribeDBEngineVersionsOutput{
				{
					DBEngineVersions: []rdsTypes.DBEngineVersion{
						availableEngineVersion("18.3"),
						deprecatedEngineVersion("17.9"),
						availableEngineVersion("18.4"),
					},
				},
			},
		}

		versions, err := listAvailableRDSEngineVersions(client, "postgres")
		if err != nil {
			t.Fatal(err)
		}
		if len(versions) != 2 {
			t.Fatalf("expected 2 available versions, got %d: %v", len(versions), versions)
		}
		if client.calls[0].Engine == nil || *client.calls[0].Engine != "postgres" {
			t.Fatalf("expected request Engine to be postgres, got %v", client.calls[0].Engine)
		}
	})

	t.Run("paginates via Marker", func(t *testing.T) {
		client := &mockRDSClient{
			outputsByCall: []*rds.DescribeDBEngineVersionsOutput{
				{
					DBEngineVersions: []rdsTypes.DBEngineVersion{availableEngineVersion("8.0")},
					Marker:           aws.String("page-2"),
				},
				{
					DBEngineVersions: []rdsTypes.DBEngineVersion{availableEngineVersion("8.4")},
				},
			},
		}

		versions, err := listAvailableRDSEngineVersions(client, "mysql")
		if err != nil {
			t.Fatal(err)
		}
		if len(versions) != 2 {
			t.Fatalf("expected 2 versions across 2 pages, got %d: %v", len(versions), versions)
		}
		if len(client.calls) != 2 {
			t.Fatalf("expected 2 DescribeDBEngineVersions calls, got %d", len(client.calls))
		}
		if client.calls[1].Marker == nil || *client.calls[1].Marker != "page-2" {
			t.Fatalf("expected second call to carry forward the marker from the first")
		}
	})

	t.Run("surfaces API errors", func(t *testing.T) {
		client := &mockRDSClient{err: errors.New("boom")}
		_, err := listAvailableRDSEngineVersions(client, "postgres")
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
	})
}

func TestCheckRDSCatalogVersions(t *testing.T) {
	t.Run("flags an out-of-date plan version and leaves an up-to-date one alone", func(t *testing.T) {
		cat := &catalog.Catalog{
			RdsService: catalog.RDSService{
				RDSPlans: []catalog.RDSPlan{
					{
						ServicePlan: domain.ServicePlan{ID: "p1"},
						DbType:      "postgres",
						DbVersion:   "18.3",
					},
					{
						ServicePlan: domain.ServicePlan{ID: "p2"},
						DbType:      "postgres",
						DbVersion:   "17.1",
					},
				},
			},
		}

		client := &mockRDSClient{
			outputsByCall: []*rds.DescribeDBEngineVersionsOutput{
				{
					DBEngineVersions: []rdsTypes.DBEngineVersion{
						availableEngineVersion("18.3"),
						availableEngineVersion("18.4"),
						availableEngineVersion("17.1"),
					},
				},
			},
		}

		findings, err := CheckRDSCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}

		// Only 1 DescribeDBEngineVersions call expected: both plans share
		// dbType postgres, so the engine is only queried once even though
		// there are 2 plans.
		if len(client.calls) != 1 {
			t.Fatalf("expected exactly 1 DescribeDBEngineVersions call (deduped by dbType), got %d", len(client.calls))
		}

		foundOutOfDate, foundUpToDate := false, false
		for _, f := range findings {
			if f.CatalogVersion == "18.3" {
				if !f.OutOfDate || f.LatestAvailable != "18.4" {
					t.Fatalf("expected 18.3 to be flagged out of date against 18.4, got %+v", f)
				}
				foundOutOfDate = true
			}
			if f.CatalogVersion == "17.1" {
				if f.OutOfDate {
					t.Fatalf("expected 17.1 to be up to date (it is AWS's latest in its track), got %+v", f)
				}
				foundUpToDate = true
			}
		}
		if !foundOutOfDate || !foundUpToDate {
			t.Fatalf("expected findings for both plan versions, got %+v", findings)
		}
	})

	t.Run("groups by dbType, querying each distinct engine once", func(t *testing.T) {
		cat := &catalog.Catalog{
			RdsService: catalog.RDSService{
				RDSPlans: []catalog.RDSPlan{
					{ServicePlan: domain.ServicePlan{ID: "p1"}, DbType: "postgres", DbVersion: "18.3"},
					{ServicePlan: domain.ServicePlan{ID: "p2"}, DbType: "mysql", DbVersion: "8.4"},
					{ServicePlan: domain.ServicePlan{ID: "p3"}, DbType: "oracle-se2", DbVersion: "19.0.0.0.ru-2026-04"},
				},
			},
		}

		client := &mockRDSClient{
			outputsByCall: []*rds.DescribeDBEngineVersionsOutput{
				{DBEngineVersions: []rdsTypes.DBEngineVersion{availableEngineVersion("18.3")}},
				{DBEngineVersions: []rdsTypes.DBEngineVersion{availableEngineVersion("8.4")}},
				{DBEngineVersions: []rdsTypes.DBEngineVersion{availableEngineVersion("19.0.0.0.ru-2026-04")}},
			},
		}

		findings, err := CheckRDSCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(client.calls) != 3 {
			t.Fatalf("expected 3 distinct DescribeDBEngineVersions calls (one per dbType), got %d", len(client.calls))
		}
		if len(findings) != 3 {
			t.Fatalf("expected 3 findings, got %d: %+v", len(findings), findings)
		}
	})

	t.Run("includes approvedMajorVersions in addition to dbVersion", func(t *testing.T) {
		cat := &catalog.Catalog{
			RdsService: catalog.RDSService{
				RDSPlans: []catalog.RDSPlan{
					{
						ServicePlan:           domain.ServicePlan{ID: "p1"},
						DbType:                "postgres",
						DbVersion:             "18.3",
						ApprovedMajorVersions: []string{"17", "16"},
					},
				},
			},
		}

		client := &mockRDSClient{
			outputsByCall: []*rds.DescribeDBEngineVersionsOutput{
				{
					DBEngineVersions: []rdsTypes.DBEngineVersion{
						availableEngineVersion("18.3"),
						availableEngineVersion("17.2"),
						availableEngineVersion("16.5"),
					},
				},
			},
		}

		findings, err := CheckRDSCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		// 1 dbVersion + 2 approvedMajorVersions = 3 findings.
		if len(findings) != 3 {
			t.Fatalf("expected 3 findings (dbVersion + 2 approved versions), got %d: %+v", len(findings), findings)
		}
	})

	t.Run("propagates API errors", func(t *testing.T) {
		cat := &catalog.Catalog{
			RdsService: catalog.RDSService{
				RDSPlans: []catalog.RDSPlan{
					{ServicePlan: domain.ServicePlan{ID: "p1"}, DbType: "postgres", DbVersion: "18.3"},
				},
			},
		}
		client := &mockRDSClient{err: errors.New("boom")}

		_, err := CheckRDSCatalogVersions(cat, client)
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
	})

	t.Run("no plans means no findings and no API calls", func(t *testing.T) {
		cat := &catalog.Catalog{}
		client := &mockRDSClient{}

		findings, err := CheckRDSCatalogVersions(cat, client)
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
