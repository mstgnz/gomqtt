package auth

import "context"

// UserReader loads users together with their permissions and role names.
type UserReader interface {
	ListUsers(ctx context.Context) ([]User, error)
	// GetUser returns ErrUserNotFound for an unknown name.
	GetUser(ctx context.Context, username string) (User, error)
}

// UserWriter changes users.
type UserWriter interface {
	// CreateUser stores the user and its roles together. It returns ErrUserExists for a used name.
	CreateUser(ctx context.Context, user User) error
	// UpdatePassword stores PasswordHash and TokenEpoch of user.
	UpdatePassword(ctx context.Context, user User) error
	// DeleteUser also removes the permissions, role links and API keys of the user.
	DeleteUser(ctx context.Context, username string) error
}

// LoginRecorder stores the time of the last login.
type LoginRecorder interface {
	RecordLogin(ctx context.Context, user User) error
}

// PermissionWriter changes the direct permissions of a user.
type PermissionWriter interface {
	// SavePermission replaces the level when the pattern exists.
	SavePermission(ctx context.Context, username string, permission Permission) error
	DeletePermission(ctx context.Context, username, topicPattern string) error
}

// RoleStore loads and changes roles.
type RoleStore interface {
	ListRoles(ctx context.Context) ([]Role, error)
	// SaveRole creates the role or replaces its description and permissions.
	SaveRole(ctx context.Context, role Role) error
	DeleteRole(ctx context.Context, name string) error
}

// RoleAssigner links users and roles.
type RoleAssigner interface {
	AssignRole(ctx context.Context, username, role string) error
	UnassignRole(ctx context.Context, username, role string) error
}

// APIKeyStore keeps API keys. Only the hash of a key is stored.
type APIKeyStore interface {
	ListAPIKeys(ctx context.Context) ([]APIKey, error)
	CreateAPIKey(ctx context.Context, key APIKey) error
	DeleteAPIKey(ctx context.Context, id string) error
}

// Store is everything the service persists.
type Store interface {
	UserReader
	UserWriter
	LoginRecorder
	PermissionWriter
	RoleStore
	RoleAssigner
	APIKeyStore
}
