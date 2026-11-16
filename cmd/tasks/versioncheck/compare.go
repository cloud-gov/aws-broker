package versioncheck

import (
	"strconv"
	"strings"
)

// compareVersions compares two version strings field-by-field on "."
// boundaries. Each field is compared numerically if both sides parse as an
// integer; the comparison stops (treating the versions as equal from that
// point on) at the first field where either side is non-numeric, since
// engine version strings get messy past the major/minor/patch numbers
// (e.g. Oracle's "19.0.0.0.ru-2026-04.rur-2026-04.r1"). This intentionally
// does not implement full semver: it only needs to answer "is a newer
// numeric version available", which these dotted-numeric-prefix engine
// version strings make simple enough to do without a dependency.
//
// Returns -1 if a < b, 0 if equal (as far as the numeric prefix goes), 1 if
// a > b.
func compareVersions(a, b string) int {
	aFields := strings.Split(a, ".")
	bFields := strings.Split(b, ".")

	for i := 0; i < len(aFields) && i < len(bFields); i++ {
		aNum, aErr := strconv.Atoi(aFields[i])
		bNum, bErr := strconv.Atoi(bFields[i])
		if aErr != nil || bErr != nil {
			// Non-numeric field on either side: stop comparing further,
			// treat as equal from here (we've already compared every
			// meaningful numeric segment up to this point).
			return 0
		}
		if aNum != bNum {
			if aNum < bNum {
				return -1
			}
			return 1
		}
	}

	// All compared fields were equal; the side with more numeric fields
	// remaining is only "greater" if those extra fields are non-zero
	// (e.g. "8.4" vs "8.4.0" should compare equal, but "8.4" vs "8.4.1"
	// should not).
	if len(aFields) == len(bFields) {
		return 0
	}
	longer, shorter := aFields, bFields
	sign := 1
	if len(bFields) > len(aFields) {
		longer, shorter = bFields, aFields
		sign = -1
	}
	for i := len(shorter); i < len(longer); i++ {
		n, err := strconv.Atoi(longer[i])
		if err != nil {
			return 0
		}
		if n != 0 {
			return sign
		}
	}
	return 0
}

// versionTrack returns the "major version track" for a version string,
// used to group versions so that a major-version upgrade (a deliberate,
// separate decision) is never conflated with a same-major patch/minor lag
// (the thing this tool should flag). Examples:
//
//	"18.3"                                  -> "18"
//	"8.4.6"                                  -> "8"
//	"19.0.0.0.ru-2026-04.rur-2026-04.r1"      -> "19"
//	"OpenSearch_2.19"                        -> "OpenSearch_2"
//	"OpenSearch_3.7"                         -> "OpenSearch_3"
func versionTrack(version string) string {
	firstDigit := strings.IndexFunc(version, func(r rune) bool {
		return r >= '0' && r <= '9'
	})
	if firstDigit < 0 {
		// No digits at all; nothing meaningful to track on.
		return version
	}
	prefix := version[:firstDigit]
	numeric := version[firstDigit:]

	major := numeric
	if dot := strings.IndexByte(numeric, '.'); dot >= 0 {
		major = numeric[:dot]
	}
	return prefix + major
}

// latest returns the version in versions that compares highest according
// to compareVersions. Returns "" if versions is empty.
func latest(versions []string) string {
	best := ""
	for _, v := range versions {
		if best == "" || compareVersions(v, best) > 0 {
			best = v
		}
	}
	return best
}

// sameTrack filters versions down to those sharing track's major-version
// track (see versionTrack).
func sameTrack(track string, versions []string) []string {
	var matches []string
	for _, v := range versions {
		if versionTrack(v) == track {
			matches = append(matches, v)
		}
	}
	return matches
}

// contains reports whether versions contains an exact (verbatim) match for v.
func contains(versions []string, v string) bool {
	for _, candidate := range versions {
		if candidate == v {
			return true
		}
	}
	return false
}
