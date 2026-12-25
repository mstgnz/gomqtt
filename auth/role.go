package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"time"
)

// Role is a named set of permissions.
type Role struct {
	Name        string       `json:"name"`
	Description string       `json:"description"`
	Permissions []Permission `json:"permissions"`
	CreatedAt   time.Time    `json:"created_at,omitzero"`
	UpdatedAt   time.Time    `json:"updated_at,omitzero"`
}

func (r Role) clone() Role {
	r.Permissions = slices.Clone(r.Permissions)
	return r
}

// Role returns a copy of the role.
func (a *Auth) Role(name string) (Role, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	role, ok := a.roles[name]
	if !ok {
		return Role{}, ErrRoleNotFound
	}
	return role.clone(), nil
}

// Roles returns copies of all roles, sorted by name.
func (a *Auth) Roles() []Role {
	a.mu.RLock()
	defer a.mu.RUnlock()
	roles := make([]Role, 0, len(a.roles))
	for _, name := range slices.Sorted(maps.Keys(a.roles)) {
		roles = append(roles, a.roles[name].clone())
	}
	return roles
}

// UserRoles returns the roles of a user.
func (a *Auth) UserRoles(username string) ([]Role, error) {
	user, err := a.User(username)
	if err != nil {
		return nil, err
	}
	roles := make([]Role, 0, len(user.Roles))
	for _, name := range user.Roles {
		if role, err := a.Role(name); err == nil {
			roles = append(roles, role)
		}
	}
	return roles, nil
}

// CreateRole adds a role.
func (a *Auth) CreateRole(ctx context.Context, name, description string, permissions []Permission) error {
	if err := validateName(name); err != nil {
		return err
	}
	return a.saveRole(ctx, name, description, permissions, true)
}

// UpdateRole replaces the description and the permissions of a role.
func (a *Auth) UpdateRole(ctx context.Context, name, description string, permissions []Permission) error {
	if err := a.saveRole(ctx, name, description, permissions, false); err != nil {
		return err
	}
	a.changed("")
	return nil
}

func (a *Auth) saveRole(ctx context.Context, name, description string, permissions []Permission, create bool) error {
	if err := validatePermissions(permissions); err != nil {
		return err
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	now := time.Now().UTC()
	role, err := a.Role(name)
	switch {
	case create && err == nil:
		return ErrRoleExists
	case !create && err != nil:
		return err
	case create:
		role = Role{Name: name, CreatedAt: now}
	}
	role.Description, role.UpdatedAt = description, now
	role.Permissions = append([]Permission{}, permissions...)
	if a.store != nil {
		if err := a.store.SaveRole(ctx, role); err != nil {
			return fmt.Errorf("save role: %w", err)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.roles[name] = role
	return nil
}

// DeleteRole removes the role and takes it from every user.
func (a *Auth) DeleteRole(ctx context.Context, name string) error {
	if err := a.deleteRole(ctx, name); err != nil {
		return err
	}
	a.changed("")
	return nil
}

func (a *Auth) deleteRole(ctx context.Context, name string) error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if _, err := a.Role(name); err != nil {
		return err
	}
	if a.store != nil {
		if err := a.store.DeleteRole(ctx, name); err != nil {
			return fmt.Errorf("delete role: %w", err)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.roles, name)
	for username, user := range a.users {
		if slices.Contains(user.Roles, name) {
			user = user.clone()
			user.Roles = slices.DeleteFunc(user.Roles, func(r string) bool { return r == name })
			a.users[username] = user
		}
	}
	return nil
}

// AssignRole gives the role to the user. Assigning it twice is not an error.
func (a *Auth) AssignRole(ctx context.Context, username, role string) error {
	err := a.changeUser(username, func() error {
		if _, err := a.Role(role); err != nil || a.store == nil {
			return err
		}
		return a.store.AssignRole(ctx, username, role)
	}, func(u *User) {
		if !slices.Contains(u.Roles, role) {
			u.Roles = append(u.Roles, role)
		}
	})
	if err != nil {
		return fmt.Errorf("assign role: %w", err)
	}
	return nil
}

// UnassignRole takes the role from the user.
func (a *Auth) UnassignRole(ctx context.Context, username, role string) error {
	err := a.changeUser(username, func() error {
		user, err := a.User(username)
		if err != nil {
			return err
		}
		if !slices.Contains(user.Roles, role) {
			return ErrRoleNotFound
		}
		if a.store == nil {
			return nil
		}
		return a.store.UnassignRole(ctx, username, role)
	}, func(u *User) {
		u.Roles = slices.DeleteFunc(u.Roles, func(r string) bool { return r == role })
	})
	if err != nil {
		return fmt.Errorf("unassign role: %w", err)
	}
	return nil
}

// LoadRolesFromFile creates the roles of the file that do not exist yet. An existing role stays
// as it is, because it may have been edited through the API.
func (a *Auth) LoadRolesFromFile(ctx context.Context, path string) error {
	data, err := os.ReadFile(path) //nolint:gosec // the path is a setting
	if err != nil {
		return fmt.Errorf("read roles file: %w", err)
	}
	var file struct {
		Roles []Role `json:"roles"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		return fmt.Errorf("parse roles file: %w", err)
	}
	for _, role := range file.Roles {
		err := a.CreateRole(ctx, role.Name, role.Description, role.Permissions)
		if err != nil && !errors.Is(err, ErrRoleExists) {
			return fmt.Errorf("role %q: %w", role.Name, err)
		}
	}
	return nil
}
