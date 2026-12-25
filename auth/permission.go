package auth

import (
	"fmt"
	"strings"

	"github.com/mstgnz/gomqtt/v2/topic"
)

// AnonymousRole names the role that holds the rights of clients without a username. Without RBAC
// or without this role they may not publish or subscribe at all.
const AnonymousRole = "anonymous"

// AccessLevel says what a permission allows.
type AccessLevel string

// Access levels. The API, the database and roles.json use these names.
const (
	Read      AccessLevel = "read"
	Write     AccessLevel = "write"
	ReadWrite AccessLevel = "readwrite"
)

const (
	usernameVariable = "{username}"
	clientIDVariable = "{client_id}"

	maxPatternLength = 500 // the key length limit of MySQL
)

// ParseAccessLevel accepts the three names only.
func ParseAccessLevel(s string) (AccessLevel, error) {
	switch level := AccessLevel(s); level {
	case Read, Write, ReadWrite:
		return level, nil
	default:
		return "", fmt.Errorf("%w: access level %q is not read, write or readwrite", ErrInvalidInput, s)
	}
}

func (l AccessLevel) allows(write bool) bool {
	return l == ReadWrite || (write && l == Write) || (!write && l == Read)
}

// Permission allows access to the topics that match TopicPattern. The pattern may contain MQTT
// wildcards and the variables {username} and {client_id}.
type Permission struct {
	TopicPattern string      `json:"topic_pattern"`
	AccessLevel  AccessLevel `json:"access_level"`
}

// Validate checks the pattern and the level.
func (p Permission) Validate() error {
	if _, err := ParseAccessLevel(string(p.AccessLevel)); err != nil {
		return err
	}
	if len(p.TopicPattern) > maxPatternLength || topic.ValidateFilter(p.TopicPattern) != nil || topic.Unshared(p.TopicPattern) != p.TopicPattern {
		return fmt.Errorf("%w: topic pattern %q", ErrInvalidInput, p.TopicPattern)
	}
	return nil
}

func validatePermissions(permissions []Permission) error {
	for _, p := range permissions {
		if err := p.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// AuthorizePublish reports whether the user may publish to the topic name.
func (a *Auth) AuthorizePublish(username, clientID, name string) error {
	return a.authorize(username, clientID, name, true)
}

// AuthorizeSubscribe reports whether the user may read every topic the filter can match.
func (a *Auth) AuthorizeSubscribe(username, clientID, filter string) error {
	return a.authorize(username, clientID, topic.Unshared(filter), false)
}

func (a *Auth) authorize(username, clientID, target string, write bool) error {
	a.mu.RLock()
	defer a.mu.RUnlock()
	user, ok := a.users[username]
	if username == "" { // the broker let an anonymous client in
		user, ok = User{Roles: []string{AnonymousRole}}, true
	}
	if !ok {
		return ErrPermissionDenied
	}
	if user.IsAdmin || granted(user.Permissions, username, clientID, target, write) {
		return nil
	}
	if a.rbac {
		for _, name := range user.Roles {
			if granted(a.roles[name].Permissions, username, clientID, target, write) {
				return nil
			}
		}
	}
	return ErrPermissionDenied
}

func granted(permissions []Permission, username, clientID, target string, write bool) bool {
	for _, p := range permissions {
		if !p.AccessLevel.allows(write) {
			continue
		}
		if pattern, ok := resolve(p.TopicPattern, username, clientID); ok && topic.Covers(pattern, target) {
			return true
		}
	}
	return false
}

// resolve fills in the variables. ok is false when a value could widen the pattern: the client
// chooses its own client ID, so "#" there would open every topic.
func resolve(pattern, username, clientID string) (string, bool) {
	for variable, value := range map[string]string{usernameVariable: username, clientIDVariable: clientID} {
		if strings.Contains(pattern, variable) && (value == "" || value[0] == '$' || strings.ContainsAny(value, "+#/{}")) {
			return "", false
		}
	}
	return strings.NewReplacer(usernameVariable, username, clientIDVariable, clientID).Replace(pattern), true
}
