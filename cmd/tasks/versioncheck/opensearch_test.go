package versioncheck

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/opensearch"

	"code.cloudfoundry.org/brokerapi/v13/domain"
	"github.com/cloud-gov/aws-broker/catalog"
)

type mockOpensearchClient struct {
	outputsByCall []*opensearch.ListVersionsOutput
	err           error
	calls         []*opensearch.ListVersionsInput
}

func (m *mockOpensearchClient) ListVersions(ctx context.Context, params *opensearch.ListVersionsInput, optFns ...func(*opensearch.Options)) (*opensearch.ListVersionsOutput, error) {
	m.calls = append(m.calls, params)
	if m.err != nil {
		return nil, m.err
	}
	idx := len(m.calls) - 1
	if idx >= len(m.outputsByCall) {
		return &opensearch.ListVersionsOutput{}, nil
	}
	return m.outputsByCall[idx], nil
}

func TestListAvailableOpensearchVersions(t *testing.T) {
	t.Run("returns all reported versions", func(t *testing.T) {
		client := &mockOpensearchClient{
			outputsByCall: []*opensearch.ListVersionsOutput{
				{Versions: []string{"OpenSearch_3.7", "OpenSearch_2.19"}},
			},
		}

		versions, err := listAvailableOpensearchVersions(client)
		if err != nil {
			t.Fatal(err)
		}
		if len(versions) != 2 {
			t.Fatalf("expected 2 versions, got %d: %v", len(versions), versions)
		}
	})

	t.Run("paginates via NextToken", func(t *testing.T) {
		client := &mockOpensearchClient{
			outputsByCall: []*opensearch.ListVersionsOutput{
				{Versions: []string{"OpenSearch_3.7"}, NextToken: aws.String("page-2")},
				{Versions: []string{"OpenSearch_2.19"}},
			},
		}

		versions, err := listAvailableOpensearchVersions(client)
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
		client := &mockOpensearchClient{err: errors.New("boom")}
		_, err := listAvailableOpensearchVersions(client)
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
	})
}

func TestCheckOpensearchCatalogVersions(t *testing.T) {
	t.Run("flags a plan still on an older OpenSearch patch within its track", func(t *testing.T) {
		cat := &catalog.Catalog{
			ElasticsearchService: catalog.ElasticsearchService{
				ElasticsearchPlans: []catalog.ElasticsearchPlan{
					{
						ServicePlan:          domain.ServicePlan{ID: "p1"},
						ElasticsearchVersion: "OpenSearch_2.19",
					},
				},
			},
		}

		client := &mockOpensearchClient{
			outputsByCall: []*opensearch.ListVersionsOutput{
				// AWS now also offers a newer 2.x and a 3.x; the plan's
				// pinned track (2) must be compared against 2.19, not
				// against the unrelated 3.x track.
				{Versions: []string{"OpenSearch_2.19", "OpenSearch_3.7"}},
			},
		}

		findings, err := CheckOpensearchCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(findings) != 1 {
			t.Fatalf("expected 1 finding, got %d: %+v", len(findings), findings)
		}
		if findings[0].OutOfDate {
			t.Fatalf("expected OpenSearch_2.19 to be up to date within its own track (2.19 is the latest 2.x), got %+v", findings[0])
		}
	})

	t.Run("flags a retired track with no matching AWS version at all", func(t *testing.T) {
		cat := &catalog.Catalog{
			ElasticsearchService: catalog.ElasticsearchService{
				ElasticsearchPlans: []catalog.ElasticsearchPlan{
					{
						ServicePlan:          domain.ServicePlan{ID: "p1"},
						ElasticsearchVersion: "OpenSearch_1.3",
					},
				},
			},
		}

		client := &mockOpensearchClient{
			outputsByCall: []*opensearch.ListVersionsOutput{
				{Versions: []string{"OpenSearch_2.19", "OpenSearch_3.7"}},
			},
		}

		findings, err := CheckOpensearchCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(findings) != 1 {
			t.Fatalf("expected 1 finding, got %d: %+v", len(findings), findings)
		}
		if !findings[0].OutOfDate || findings[0].LatestAvailable != "" {
			t.Fatalf("expected OpenSearch_1.3's retired track to be flagged out of date with no LatestAvailable, got %+v", findings[0])
		}
	})

	t.Run("includes approvedMajorVersions", func(t *testing.T) {
		cat := &catalog.Catalog{
			ElasticsearchService: catalog.ElasticsearchService{
				ElasticsearchPlans: []catalog.ElasticsearchPlan{
					{
						ServicePlan:           domain.ServicePlan{ID: "p1"},
						ElasticsearchVersion:  "OpenSearch_3.7",
						ApprovedMajorVersions: []string{"OpenSearch_2.19"},
					},
				},
			},
		}

		client := &mockOpensearchClient{
			outputsByCall: []*opensearch.ListVersionsOutput{
				{Versions: []string{"OpenSearch_2.19", "OpenSearch_3.7"}},
			},
		}

		findings, err := CheckOpensearchCatalogVersions(cat, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(findings) != 2 {
			t.Fatalf("expected 2 findings (elasticsearchVersion + 1 approved version), got %d: %+v", len(findings), findings)
		}
		// Only 1 API call: OpenSearch has no per-plan engine, so it is
		// queried once total regardless of how many distinct versions are
		// referenced.
		if len(client.calls) != 1 {
			t.Fatalf("expected 1 ListVersions call total, got %d", len(client.calls))
		}
	})

	t.Run("propagates API errors", func(t *testing.T) {
		cat := &catalog.Catalog{
			ElasticsearchService: catalog.ElasticsearchService{
				ElasticsearchPlans: []catalog.ElasticsearchPlan{
					{ServicePlan: domain.ServicePlan{ID: "p1"}, ElasticsearchVersion: "OpenSearch_3.7"},
				},
			},
		}
		client := &mockOpensearchClient{err: errors.New("boom")}

		_, err := CheckOpensearchCatalogVersions(cat, client)
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
	})

	t.Run("no plans means no findings and no API calls", func(t *testing.T) {
		cat := &catalog.Catalog{}
		client := &mockOpensearchClient{}

		findings, err := CheckOpensearchCatalogVersions(cat, client)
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
