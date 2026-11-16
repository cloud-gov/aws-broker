package versioncheck

import (
	"testing"
)

func TestCompareVersions(t *testing.T) {
	testCases := map[string]struct {
		a, b string
		want int
	}{
		"equal simple":                                        {"18.3", "18.3", 0},
		"a less than b":                                       {"18.2", "18.3", -1},
		"a greater than b":                                    {"18.4", "18.3", 1},
		"different lengths, equal":                            {"8.4", "8.4.0", 0},
		"different lengths, a greater":                        {"8.4.1", "8.4", 1},
		"different lengths, b greater":                        {"8.4", "8.4.1", -1},
		"non-numeric trailing field":                          {"9.1", "9.1-preview", 0},
		"oracle-style version, equal":                         {"19.0.0.0.ru-2026-04.rur-2026-04.r1", "19.0.0.0.ru-2026-04.rur-2026-04.r1", 0},
		"oracle-style version, differ in numeric prefix only": {"19.0.0.1.ru-2026-04", "19.0.0.0.ru-2026-04", 1},
		"single-field versions":                               {"9", "8", 1},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			got := compareVersions(test.a, test.b)
			if got != test.want {
				t.Fatalf("compareVersions(%q, %q) = %d, want %d", test.a, test.b, got, test.want)
			}
		})
	}
}

func TestVersionTrack(t *testing.T) {
	testCases := map[string]struct {
		version string
		want    string
	}{
		"postgres major.minor":   {"18.3", "18"},
		"mysql major.minor":      {"8.4", "8"},
		"oracle long version":    {"19.0.0.0.ru-2026-04.rur-2026-04.r1", "19"},
		"opensearch versioned":   {"OpenSearch_3.7", "OpenSearch_3"},
		"opensearch other major": {"OpenSearch_2.19", "OpenSearch_2"},
		"no dot, just major":     {"9", "9"},
		"no digits at all":       {"latest", "latest"},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			got := versionTrack(test.version)
			if got != test.want {
				t.Fatalf("versionTrack(%q) = %q, want %q", test.version, got, test.want)
			}
		})
	}
}

func TestLatest(t *testing.T) {
	testCases := map[string]struct {
		versions []string
		want     string
	}{
		"empty":                   {nil, ""},
		"single":                  {[]string{"8.4"}, "8.4"},
		"picks highest":           {[]string{"8.0", "8.4", "8.2"}, "8.4"},
		"patch versions compared": {[]string{"8.4.1", "8.4.10", "8.4.2"}, "8.4.10"},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			got := latest(test.versions)
			if got != test.want {
				t.Fatalf("latest(%v) = %q, want %q", test.versions, got, test.want)
			}
		})
	}
}

func TestSameTrack(t *testing.T) {
	versions := []string{"18.3", "18.4", "17.5", "16.9"}
	got := sameTrack("18", versions)
	if len(got) != 2 {
		t.Fatalf("expected 2 versions in track 18, got %d: %v", len(got), got)
	}
	for _, v := range got {
		if versionTrack(v) != "18" {
			t.Fatalf("unexpected version %q in track 18 result", v)
		}
	}
}

func TestContains(t *testing.T) {
	versions := []string{"8.4", "9.1"}
	if !contains(versions, "8.4") {
		t.Fatal("expected contains to find exact match")
	}
	if contains(versions, "8.40") {
		t.Fatal("expected contains not to match on substring/prefix")
	}
}

func TestDedupeStrings(t *testing.T) {
	testCases := map[string]struct {
		in   []string
		want []string
	}{
		"removes duplicates preserving order": {
			in:   []string{"a", "b", "a", "c", "b"},
			want: []string{"a", "b", "c"},
		},
		"drops empty strings": {
			in:   []string{"", "a", ""},
			want: []string{"a"},
		},
		"empty input": {
			in:   nil,
			want: nil,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			got := dedupeStrings(test.in)
			if len(got) != len(test.want) {
				t.Fatalf("dedupeStrings(%v) = %v, want %v", test.in, got, test.want)
			}
			for i := range got {
				if got[i] != test.want[i] {
					t.Fatalf("dedupeStrings(%v) = %v, want %v", test.in, got, test.want)
				}
			}
		})
	}
}
