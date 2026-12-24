package topic

import (
	"strings"
	"testing"
)

func TestMatch(t *testing.T) {
	tests := []struct {
		filter, name string
		want         bool
	}{
		{"a/b", "a/b", true},
		{"a", "a/b", false},
		{"a/b", "a", false},
		{"a/+", "a/b", true},
		{"a/+", "a", false},
		{"a/+", "a/", true},
		{"a/+", "a/b/c", false},
		{"+/+", "/a", true},
		{"/+", "/a", true},
		{"+", "/a", false},
		{"a/#", "a", true},
		{"a/#", "a/b/c", true},
		{"a/#", "ab", false},
		{"a/+/#", "a", false},
		{"a/+/#", "a/b", true},
		{"a/#/c", "a/b/c", false},
		{"#", "a/b", true},
		{"#", "$SYS/x", false},
		{"+/x", "$SYS/x", false},
		{"$SYS/#", "$SYS/x", true},
		{"", "a", false},
		{"#", "", false},
	}
	for _, tt := range tests {
		if got := Match(tt.filter, tt.name); got != tt.want {
			t.Errorf("Match(%q, %q) = %v, want %v", tt.filter, tt.name, got, tt.want)
		}
	}
}

func TestCovers(t *testing.T) {
	tests := []struct {
		grant, filter string
		want          bool
	}{
		{"#", "a/#", true},
		{"#", "#", true},
		{"#", "$SYS/#", false},
		{"+/#", "$SYS/x", false},
		{"$SYS/#", "$SYS/+", true},
		{"a/+", "a/#", false},
		{"a/+", "a/+", true},
		{"a/+", "a/b", true},
		{"a/b", "a/+", false},
		{"a/#", "a", true},
		{"a/#", "a/+/c", true},
		{"a/#", "+/b", false},
		{"a/b", "a/b/c", false},
		{"a/b/c", "a/b", false},
		{"", "a", false},
		{"a", "", false},
	}
	for _, tt := range tests {
		if got := Covers(tt.grant, tt.filter); got != tt.want {
			t.Errorf("Covers(%q, %q) = %v, want %v", tt.grant, tt.filter, got, tt.want)
		}
	}
}

func TestValidate(t *testing.T) {
	long := strings.Repeat("a", MaxLength+1)
	for _, name := range []string{"", "a/+", "a#", "a\x00b", "a\xff", long} {
		if ValidateName(name) == nil {
			t.Errorf("ValidateName(%.20q) accepted", name)
		}
	}
	for _, name := range []string{"a", "/", "a//b", "$SYS/x"} {
		if err := ValidateName(name); err != nil {
			t.Errorf("ValidateName(%q) = %v", name, err)
		}
	}
	for _, filter := range []string{"", "a/#/b", "a#", "a+/b", "$share", "$share/g", "$share//a", "$share/g/", "$share/+/a", "$share/g/a#", "\x00", long} {
		if ValidateFilter(filter) == nil {
			t.Errorf("ValidateFilter(%.20q) accepted", filter)
		}
	}
	for _, filter := range []string{"#", "+", "+/a/#", "/", "$share/g/a/#", "$SYS/#"} {
		if err := ValidateFilter(filter); err != nil {
			t.Errorf("ValidateFilter(%q) = %v", filter, err)
		}
	}
}

func TestUnshared(t *testing.T) {
	if got := Unshared("$share/g/a/b"); got != "a/b" {
		t.Errorf("Unshared = %q", got)
	}
	if got := Unshared("a/b"); got != "a/b" {
		t.Errorf("Unshared = %q", got)
	}
}
