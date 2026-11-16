package versioncheck

import (
	"fmt"
	"strings"
)

// FormatReport renders findings as a human-readable report, suitable for
// logging or forwarding to Slack. It lists every finding (not just the
// out-of-date ones) so the report also serves as positive confirmation of
// what was checked, followed by a summary count.
func FormatReport(findings []Finding) string {
	if len(findings) == 0 {
		return "catalog version check: no versions found in the catalog to check"
	}

	var b strings.Builder
	outOfDateCount := 0

	for _, f := range findings {
		label := f.Service
		if f.Engine != "" {
			label = fmt.Sprintf("%s/%s", f.Service, f.Engine)
		}

		if f.OutOfDate {
			outOfDateCount++
			if f.LatestAvailable != "" {
				fmt.Fprintf(&b, "[OUT OF DATE] %s track %q: catalog has %q, AWS latest is %q\n", label, f.Track, f.CatalogVersion, f.LatestAvailable)
			} else {
				fmt.Fprintf(&b, "[OUT OF DATE] %s track %q: catalog has %q; %s\n", label, f.Track, f.CatalogVersion, f.Detail)
			}
			continue
		}

		fmt.Fprintf(&b, "[up to date]  %s track %q: catalog has %q (AWS latest: %q)\n", label, f.Track, f.CatalogVersion, f.LatestAvailable)
	}

	fmt.Fprintf(&b, "\nsummary: %d version(s) checked, %d out of date\n", len(findings), outOfDateCount)

	return b.String()
}
