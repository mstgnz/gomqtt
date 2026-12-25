// Package topic holds the topic name and topic filter rules, section 4.7 of MQTT 3.1.1 and MQTT 5.
// The broker, the permission check, the storage and the plugins all use this one copy.
package topic

import (
	"errors"
	"strings"
	"unicode/utf8"
)

// MaxLength is the largest topic the protocol can carry: a two byte length prefix.
const MaxLength = 65535

const sharePrefix = "$share/"

var (
	// ErrInvalidName reports a topic name that cannot be published to.
	ErrInvalidName = errors.New("invalid topic name")
	// ErrInvalidFilter reports a topic filter that cannot be subscribed to.
	ErrInvalidFilter = errors.New("invalid topic filter")
)

// ValidateName checks a topic name used in PUBLISH or in a will.
func ValidateName(name string) error {
	if !validText(name) || strings.ContainsAny(name, "+#") {
		return ErrInvalidName
	}
	return nil
}

// ValidateFilter checks a topic filter, including the $share/{group}/{filter} form.
func ValidateFilter(filter string) error {
	if !validText(filter) {
		return ErrInvalidFilter
	}
	if filter == "$share" || strings.HasPrefix(filter, sharePrefix) {
		group, rest, ok := SplitShared(filter)
		if !ok || strings.ContainsAny(group, "+#") {
			return ErrInvalidFilter
		}
		filter = rest
	}
	levels := strings.Split(filter, "/")
	for i, level := range levels {
		if strings.Contains(level, "#") && (level != "#" || i != len(levels)-1) {
			return ErrInvalidFilter
		}
		if strings.Contains(level, "+") && level != "+" {
			return ErrInvalidFilter
		}
	}
	return nil
}

// SplitShared splits $share/{group}/{filter}. ok is false when s is not a complete shared filter.
func SplitShared(s string) (group, filter string, ok bool) {
	rest, found := strings.CutPrefix(s, sharePrefix)
	if !found {
		return "", "", false
	}
	group, filter, found = strings.Cut(rest, "/")
	if !found || group == "" || filter == "" {
		return "", "", false
	}
	return group, filter, true
}

// Unshared returns the filter without its $share/{group}/ prefix.
func Unshared(filter string) string {
	if _, rest, ok := SplitShared(filter); ok {
		return rest
	}
	return filter
}

// Match reports whether filter matches the topic name. A filter that starts with a wildcard
// does not match a name that starts with $ (MQTT-4.7.2-1).
func Match(filter, name string) bool {
	if filter == "" || name == "" || startsWildcardOnSystem(filter, name) {
		return false
	}
	for {
		f, fRest, fMore := strings.Cut(filter, "/")
		if f == "#" {
			return !fMore
		}
		n, nRest, nMore := strings.Cut(name, "/")
		if f != "+" && f != n {
			return false
		}
		if !fMore || !nMore {
			// "a/#" also matches its parent level "a".
			return fMore == nMore || (fMore && fRest == "#")
		}
		filter, name = fRest, nRest
	}
}

// Covers reports whether every topic name that filter can match is also matched by grant.
// The permission check uses it: a user granted "a/+" must not subscribe to "a/#".
func Covers(grant, filter string) bool {
	if grant == "" || filter == "" || startsWildcardOnSystem(grant, filter) {
		return false
	}
	for {
		g, gRest, gMore := strings.Cut(grant, "/")
		if g == "#" {
			return !gMore
		}
		f, fRest, fMore := strings.Cut(filter, "/")
		if f == "#" || (g != "+" && g != f) {
			return false
		}
		if !gMore || !fMore {
			return gMore == fMore || (gMore && gRest == "#")
		}
		grant, filter = gRest, fRest
	}
}

func startsWildcardOnSystem(filter, name string) bool {
	return name[0] == '$' && (filter[0] == '+' || filter[0] == '#')
}

func validText(s string) bool {
	return s != "" && len(s) <= MaxLength && ValidText(s)
}

// ValidText reports whether s is text that MQTT allows (MQTT-1.5.3-1, MQTT-1.5.3-2) and that
// both databases can store.
func ValidText(s string) bool { return utf8.ValidString(s) && !strings.ContainsRune(s, 0) }
