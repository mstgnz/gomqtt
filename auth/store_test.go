package auth

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
)

var errStore = errors.New("store is down")

// fakeStore keeps real state, like the database does.
type fakeStore struct {
	mu    sync.Mutex
	users map[string]User
	roles map[string]Role
	keys  map[string]APIKey
	down  bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{users: map[string]User{}, roles: map[string]Role{}, keys: map[string]APIKey{}}
}

func (s *fakeStore) do(f func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return errStore
	}
	return f()
}

func (s *fakeStore) change(name string, f func(*User)) error {
	return s.do(func() error {
		user, ok := s.users[name]
		if !ok {
			return ErrUserNotFound
		}
		user = user.clone()
		f(&user)
		s.users[name] = user
		return nil
	})
}

func (s *fakeStore) ListUsers(context.Context) (users []User, err error) {
	err = s.do(func() error { users = slices.Collect(maps.Values(s.users)); return nil })
	return users, err
}

func (s *fakeStore) GetUser(_ context.Context, name string) (user User, err error) {
	err = s.do(func() error {
		var ok bool
		if user, ok = s.users[name]; !ok {
			return ErrUserNotFound
		}
		return nil
	})
	return user.clone(), err
}

func (s *fakeStore) CreateUser(_ context.Context, user User) error {
	return s.do(func() error {
		if _, ok := s.users[user.Username]; ok {
			return ErrUserExists
		}
		s.users[user.Username] = user.clone()
		return nil
	})
}

func (s *fakeStore) UpdatePassword(_ context.Context, user User) error {
	return s.change(user.Username, func(u *User) { u.PasswordHash, u.TokenEpoch = user.PasswordHash, user.TokenEpoch })
}

func (s *fakeStore) DeleteUser(_ context.Context, name string) error {
	return s.do(func() error { delete(s.users, name); return nil })
}

func (s *fakeStore) RecordLogin(_ context.Context, user User) error {
	return s.change(user.Username, func(u *User) { u.LastLogin = user.LastLogin })
}

func (s *fakeStore) SavePermission(_ context.Context, name string, p Permission) error {
	return s.change(name, func(u *User) {
		u.Permissions = append(slices.DeleteFunc(u.Permissions, func(q Permission) bool { return q.TopicPattern == p.TopicPattern }), p)
	})
}

func (s *fakeStore) DeletePermission(_ context.Context, name, pattern string) error {
	return s.change(name, func(u *User) {
		u.Permissions = slices.DeleteFunc(u.Permissions, func(q Permission) bool { return q.TopicPattern == pattern })
	})
}

func (s *fakeStore) ListRoles(context.Context) (roles []Role, err error) {
	err = s.do(func() error { roles = slices.Collect(maps.Values(s.roles)); return nil })
	return roles, err
}

func (s *fakeStore) SaveRole(_ context.Context, role Role) error {
	return s.do(func() error { s.roles[role.Name] = role.clone(); return nil })
}

func (s *fakeStore) DeleteRole(_ context.Context, name string) error {
	return s.do(func() error { delete(s.roles, name); return nil })
}

func (s *fakeStore) AssignRole(_ context.Context, name, role string) error {
	return s.change(name, func(u *User) { u.Roles = append(u.Roles, role) })
}

func (s *fakeStore) UnassignRole(_ context.Context, name, role string) error {
	return s.change(name, func(u *User) { u.Roles = slices.DeleteFunc(u.Roles, func(r string) bool { return r == role }) })
}

func (s *fakeStore) ListAPIKeys(context.Context) (keys []APIKey, err error) {
	err = s.do(func() error { keys = slices.Collect(maps.Values(s.keys)); return nil })
	return keys, err
}

func (s *fakeStore) CreateAPIKey(_ context.Context, key APIKey) error {
	return s.do(func() error { s.keys[key.ID] = key; return nil })
}

func (s *fakeStore) DeleteAPIKey(_ context.Context, id string) error {
	return s.do(func() error { delete(s.keys, id); return nil })
}

func TestStateSurvivesARestart(t *testing.T) {
	ctx := t.Context()
	store := newFakeStore()
	a := newAuth(t, store)
	a.SetRBAC(true, "")
	addUser(t, a, "root", true)
	addUser(t, a, "ann", false)
	grant(t, a, "ann", "own/#", Read)
	if err := a.CreateRole(ctx, "op", "", []Permission{{"op/#", Write}}); err != nil {
		t.Fatal(err)
	}
	if err := a.AssignRole(ctx, "ann", "op"); err != nil {
		t.Fatal(err)
	}
	secret, key, err := a.CreateAPIKey(ctx, "ann", "", 0)
	if err != nil {
		t.Fatal(err)
	}

	b := newAuth(t, store)
	b.SetRBAC(true, "")
	if err := b.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Authenticate(ctx, "ann", testPassword); err != nil {
		t.Errorf("login: %v", err)
	}
	if b.AuthorizeSubscribe("ann", "c", "own/x") != nil || b.AuthorizePublish("ann", "c", "op/x") != nil {
		t.Error("permissions were not loaded")
	}
	if _, err := b.AuthenticateAPIKey(secret); err != nil {
		t.Errorf("api key: %v", err)
	}

	for name, step := range map[string]error{
		"revoke key":        b.RevokeAPIKey(ctx, key.ID),
		"set password":      b.SetPassword(ctx, "ann", "another password"),
		"remove permission": b.RemovePermission(ctx, "ann", "own/#"),
		"unassign":          b.UnassignRole(ctx, "ann", "op"),
		"delete role":       b.DeleteRole(ctx, "op"),
		"delete user":       b.DeleteUser(ctx, "ann"),
	} {
		if step != nil {
			t.Errorf("%s: %v", name, step)
		}
	}
	if len(store.users) != 1 || len(store.roles) != 0 || len(store.keys) != 0 {
		t.Errorf("left in the store: %v %v %v", store.users, store.roles, store.keys)
	}
}

// The command line may add a user while the broker runs.
func TestLoginSeesAUserAddedByAnotherProcess(t *testing.T) {
	store := newFakeStore()
	broker, cli := newAuth(t, store), newAuth(t, store)
	addUser(t, cli, "root", true)
	if _, err := broker.Authenticate(t.Context(), "root", testPassword); err != nil {
		t.Fatal(err)
	}
	if broker.AuthorizePublish("root", "c", "x") != nil {
		t.Error("the new admin has no rights")
	}
	if err := store.DeleteUser(t.Context(), "root"); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.Authenticate(t.Context(), "root", testPassword); !errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("deleted user: %v", err)
	}
}

func TestFailedStoreCallChangesNothing(t *testing.T) {
	ctx := t.Context()
	store := newFakeStore()
	a := newAuth(t, store)
	addUser(t, a, "root", true)
	addUser(t, a, "ann", false)
	grant(t, a, "ann", "a", Read)
	if err := a.CreateRole(ctx, "op", "old", nil); err != nil {
		t.Fatal(err)
	}
	secret, key, _ := a.CreateAPIKey(ctx, "ann", "", 0)
	before, _ := a.User("ann")

	store.down = true
	_, createErr := a.addUser(ctx, User{Username: "bob"})
	_, _, keyErr := a.CreateAPIKey(ctx, "ann", "", 0)
	_, loginErr := a.Authenticate(ctx, "ann", testPassword)
	for name, err := range map[string]error{
		"create": createErr, "key": keyErr, "login": loginErr,
		"load":       a.Load(ctx),
		"password":   a.SetPassword(ctx, "ann", "another password"),
		"grant":      a.SetPermission(ctx, "ann", Permission{"#", ReadWrite}),
		"revoke":     a.RemovePermission(ctx, "ann", "a"),
		"assign":     a.AssignRole(ctx, "ann", "op"),
		"new role":   a.CreateRole(ctx, "new", "", nil),
		"edit role":  a.UpdateRole(ctx, "op", "new", nil),
		"drop role":  a.DeleteRole(ctx, "op"),
		"revoke key": a.RevokeAPIKey(ctx, key.ID),
		"delete":     a.DeleteUser(ctx, "ann"),
	} {
		if !errors.Is(err, errStore) {
			t.Errorf("%s: err = %v, want the store error", name, err)
		}
	}
	after, err := a.User("ann")
	if err != nil || after.TokenEpoch != before.TokenEpoch || len(after.Permissions) != 1 || len(after.Roles) != 0 {
		t.Errorf("user changed: %+v, %v", after, err)
	}
	if role, err := a.Role("op"); err != nil || role.Description != "old" || len(a.Roles()) != 1 {
		t.Errorf("roles changed: %+v, %v", role, err)
	}
	if _, err := a.AuthenticateAPIKey(secret); err != nil {
		t.Errorf("key was revoked: %v", err)
	}
}
