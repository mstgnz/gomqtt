package storage

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/mstgnz/gomqtt/v2/auth"
)

var _ auth.Store = (*Store)(nil)

const userColumns = "SELECT username, password_hash, token_epoch, is_admin, created_at, last_login FROM gomqtt_users"

// ListUsers returns all users with their permissions and roles, in three queries.
func (s *Store) ListUsers(ctx context.Context) ([]auth.User, error) {
	return s.users(ctx, "", nil)
}

// GetUser returns auth.ErrUserNotFound for an unknown name.
func (s *Store) GetUser(ctx context.Context, username string) (auth.User, error) {
	users, err := s.users(ctx, " WHERE username = ?", []any{username})
	switch {
	case err != nil:
		return auth.User{}, err
	case len(users) == 0:
		return auth.User{}, auth.ErrUserNotFound
	}
	return users[0], nil
}

func (s *Store) users(ctx context.Context, filter string, args []any) ([]auth.User, error) {
	rows, err := s.query(ctx, s.db, userColumns+filter+" ORDER BY username", args...)
	if err != nil {
		return nil, fmt.Errorf("list users: %w", err)
	}
	users, err := collect(rows, func(u *auth.User) []any {
		u.Permissions, u.Roles = []auth.Permission{}, []string{}
		return []any{&u.Username, nullText{&u.PasswordHash}, &u.TokenEpoch, &u.IsAdmin, &u.CreatedAt, nullTime{&u.LastLogin}}
	})
	if err != nil {
		return nil, fmt.Errorf("list users: %w", err)
	}
	permissions, err := s.permissions(ctx, "SELECT username, topic_pattern, access_level FROM gomqtt_permissions"+filter+" ORDER BY topic_pattern", args)
	if err != nil {
		return nil, fmt.Errorf("list permissions: %w", err)
	}
	rows, err = s.query(ctx, s.db, "SELECT username, role_name FROM gomqtt_user_roles"+filter+" ORDER BY role_name", args...)
	if err != nil {
		return nil, fmt.Errorf("list user roles: %w", err)
	}
	links, err := collect(rows, func(l *[2]string) []any { return []any{&l[0], &l[1]} })
	if err != nil {
		return nil, fmt.Errorf("list user roles: %w", err)
	}
	roles := make(map[string][]string)
	for _, link := range links {
		roles[link[0]] = append(roles[link[0]], link[1])
	}
	for i := range users {
		users[i].Permissions = append(users[i].Permissions, permissions[users[i].Username]...)
		users[i].Roles = append(users[i].Roles, roles[users[i].Username]...)
	}
	return users, nil
}

// permissions groups the rows (owner, pattern, level) by owner.
func (s *Store) permissions(ctx context.Context, query string, args []any) (map[string][]auth.Permission, error) {
	type row struct {
		owner string
		auth.Permission
	}
	rows, err := s.query(ctx, s.db, query, args...)
	if err != nil {
		return nil, err
	}
	items, err := collect(rows, func(r *row) []any { return []any{&r.owner, &r.TopicPattern, &r.AccessLevel} })
	if err != nil {
		return nil, err
	}
	grouped := make(map[string][]auth.Permission)
	for _, item := range items {
		grouped[item.owner] = append(grouped[item.owner], item.Permission)
	}
	return grouped, nil
}

// CreateUser stores a user and its role links.
func (s *Store) CreateUser(ctx context.Context, u auth.User) error {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		_, err := s.exec(ctx, tx, "INSERT INTO gomqtt_users (username, password_hash, token_epoch, is_admin, created_at, last_login) VALUES (?, ?, ?, ?, ?, ?)",
			u.Username, textOrNull(u.PasswordHash), u.TokenEpoch, u.IsAdmin, u.CreatedAt.UTC(), timeOrNull(u.LastLogin))
		if err != nil {
			return err
		}
		for _, role := range u.Roles {
			if _, err := s.exec(ctx, tx, "INSERT INTO gomqtt_user_roles (username, role_name) VALUES (?, ?)", u.Username, role); err != nil {
				return err
			}
		}
		return nil
	})
	return s.wrap("create user", err, auth.ErrUserExists, auth.ErrRoleNotFound)
}

// UpdatePassword stores the password hash and the token epoch.
func (s *Store) UpdatePassword(ctx context.Context, u auth.User) error {
	n, err := s.exec(ctx, s.db, "UPDATE gomqtt_users SET password_hash = ?, token_epoch = ? WHERE username = ?", textOrNull(u.PasswordHash), u.TokenEpoch, u.Username)
	return oneRow("update password", n, err, auth.ErrUserNotFound)
}

// RecordLogin stores the time of the last login.
func (s *Store) RecordLogin(ctx context.Context, u auth.User) error {
	n, err := s.exec(ctx, s.db, "UPDATE gomqtt_users SET last_login = ? WHERE username = ?", timeOrNull(u.LastLogin), u.Username)
	return oneRow("record login", n, err, auth.ErrUserNotFound)
}

// DeleteUser removes the user. Foreign keys remove what belongs to it.
func (s *Store) DeleteUser(ctx context.Context, username string) error {
	n, err := s.exec(ctx, s.db, "DELETE FROM gomqtt_users WHERE username = ?", username)
	return oneRow("delete user", n, err, auth.ErrUserNotFound)
}

// SavePermission adds a permission or changes its level.
func (s *Store) SavePermission(ctx context.Context, username string, p auth.Permission) error {
	_, err := s.exec(ctx, s.db, "INSERT INTO gomqtt_permissions (username, topic_pattern, access_level) VALUES (?, ?, ?)"+
		s.dialect.upsert([]string{"username", "topic_pattern"}, []string{"access_level"}), username, p.TopicPattern, string(p.AccessLevel))
	return s.wrap("save permission", err, nil, auth.ErrUserNotFound)
}

// DeletePermission removes a permission.
func (s *Store) DeletePermission(ctx context.Context, username, pattern string) error {
	n, err := s.exec(ctx, s.db, "DELETE FROM gomqtt_permissions WHERE username = ? AND topic_pattern = ?", username, pattern)
	return oneRow("delete permission", n, err, auth.ErrPermissionNotFound)
}

// ListRoles returns all roles with their permissions.
func (s *Store) ListRoles(ctx context.Context) ([]auth.Role, error) {
	rows, err := s.query(ctx, s.db, "SELECT name, description, created_at, updated_at FROM gomqtt_roles ORDER BY name")
	if err != nil {
		return nil, fmt.Errorf("list roles: %w", err)
	}
	roles, err := collect(rows, func(r *auth.Role) []any { return []any{&r.Name, &r.Description, &r.CreatedAt, &r.UpdatedAt} })
	if err != nil {
		return nil, fmt.Errorf("list roles: %w", err)
	}
	permissions, err := s.permissions(ctx, "SELECT role_name, topic_pattern, access_level FROM gomqtt_role_permissions ORDER BY topic_pattern", nil)
	if err != nil {
		return nil, fmt.Errorf("list role permissions: %w", err)
	}
	for i := range roles {
		roles[i].Permissions = append([]auth.Permission{}, permissions[roles[i].Name]...)
	}
	return roles, nil
}

// SaveRole creates a role or replaces its description and permissions.
func (s *Store) SaveRole(ctx context.Context, r auth.Role) error {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		_, err := s.exec(ctx, tx, "INSERT INTO gomqtt_roles (name, description, created_at, updated_at) VALUES (?, ?, ?, ?)"+
			s.dialect.upsert([]string{"name"}, []string{"description", "updated_at"}), r.Name, r.Description, r.CreatedAt.UTC(), r.UpdatedAt.UTC())
		if err != nil {
			return err
		}
		if _, err := s.exec(ctx, tx, "DELETE FROM gomqtt_role_permissions WHERE role_name = ?", r.Name); err != nil {
			return err
		}
		for _, p := range r.Permissions {
			if _, err := s.exec(ctx, tx, "INSERT INTO gomqtt_role_permissions (role_name, topic_pattern, access_level) VALUES (?, ?, ?)",
				r.Name, p.TopicPattern, string(p.AccessLevel)); err != nil {
				return err
			}
		}
		return nil
	})
	return s.wrap("save role", err, auth.ErrInvalidInput, nil) // the same pattern twice in one role
}

// DeleteRole removes the role. Foreign keys remove its permissions and links.
func (s *Store) DeleteRole(ctx context.Context, name string) error {
	n, err := s.exec(ctx, s.db, "DELETE FROM gomqtt_roles WHERE name = ?", name)
	return oneRow("delete role", n, err, auth.ErrRoleNotFound)
}

// AssignRole links a role to a user. An existing link is not an error.
func (s *Store) AssignRole(ctx context.Context, username, role string) error {
	_, err := s.exec(ctx, s.db, "INSERT INTO gomqtt_user_roles (username, role_name) VALUES (?, ?)"+
		s.dialect.upsert([]string{"username", "role_name"}, []string{"role_name"}), username, role)
	return s.wrap("assign role", err, nil, auth.ErrRoleNotFound)
}

// UnassignRole removes the link.
func (s *Store) UnassignRole(ctx context.Context, username, role string) error {
	n, err := s.exec(ctx, s.db, "DELETE FROM gomqtt_user_roles WHERE username = ? AND role_name = ?", username, role)
	return oneRow("unassign role", n, err, auth.ErrRoleNotFound)
}

// ListAPIKeys returns all keys.
func (s *Store) ListAPIKeys(ctx context.Context) ([]auth.APIKey, error) {
	rows, err := s.query(ctx, s.db, "SELECT id, key_hash, username, description, created_at, expires_at FROM gomqtt_api_keys")
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	keys, err := collect(rows, func(k *auth.APIKey) []any {
		return []any{&k.ID, &k.Hash, &k.Username, &k.Description, &k.CreatedAt, nullTime{&k.ExpiresAt}}
	})
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	return keys, nil
}

// CreateAPIKey stores a key.
func (s *Store) CreateAPIKey(ctx context.Context, k auth.APIKey) error {
	_, err := s.exec(ctx, s.db, "INSERT INTO gomqtt_api_keys (id, key_hash, username, description, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?)",
		k.ID, k.Hash, k.Username, k.Description, k.CreatedAt.UTC(), timeOrNull(k.ExpiresAt))
	return s.wrap("create api key", err, nil, auth.ErrUserNotFound)
}

// DeleteAPIKey removes a key.
func (s *Store) DeleteAPIKey(ctx context.Context, id string) error {
	n, err := s.exec(ctx, s.db, "DELETE FROM gomqtt_api_keys WHERE id = ?", id)
	return oneRow("delete api key", n, err, auth.ErrInvalidAPIKey)
}

// wrap turns a constraint violation into the given sentinel. A nil sentinel keeps the error.
func (s *Store) wrap(action string, err, onUnique, onForeignKey error) error {
	if err == nil {
		return nil
	}
	switch v := s.dialect.violation(err); {
	case v == uniqueConstraint && onUnique != nil:
		return fmt.Errorf("%s: %w", action, onUnique)
	case v == foreignKey && onForeignKey != nil:
		return fmt.Errorf("%s: %w", action, onForeignKey)
	}
	return fmt.Errorf("%s: %w", action, err)
}

func oneRow(action string, n int64, err, missing error) error {
	switch {
	case err != nil:
		return fmt.Errorf("%s: %w", action, err)
	case n == 0:
		return fmt.Errorf("%s: %w", action, missing)
	}
	return nil
}

// nullText reads NULL as an empty string.
type nullText struct{ s *string }

func (n nullText) Scan(value any) error {
	var v sql.NullString
	if err := v.Scan(value); err != nil {
		return err
	}
	*n.s = v.String
	return nil
}

func textOrNull(s string) any {
	if s == "" {
		return nil
	}
	return s
}
