package api

import (
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The specification is written by hand, so this test keeps its routes equal to the real ones.
func TestSpecHasEveryRoute(t *testing.T) {
	path := regexp.MustCompile(`^  (/\S*):$`)
	method := regexp.MustCompile(`^    (get|post|put|delete):$`)
	documented := map[string]bool{}
	current := ""
	for line := range strings.Lines(string(docsSpec)) {
		line = strings.TrimRight(line, "\n")
		if m := path.FindStringSubmatch(line); m != nil {
			current = strings.Replace(m[1], "{topic}", "*", 1) // topics contain slashes
		}
		if m := method.FindStringSubmatch(line); m != nil {
			documented[strings.ToUpper(m[1])+" "+current] = true
		}
	}
	want := slices.Sorted(maps.Keys(expectedAccess))
	if got := slices.Sorted(maps.Keys(documented)); !slices.Equal(got, want) {
		t.Errorf("scalar.yaml has the routes\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
