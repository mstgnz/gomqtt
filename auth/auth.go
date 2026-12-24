package auth

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

// Errors callers can test for.
var (
	ErrInvalidCredentials = errors.New("invalid credentials")
	ErrInvalidToken       = errors.New("invalid token")
	ErrInvalidAPIKey      = errors.New("invalid api key")
	ErrInvalidInput       = errors.New("invalid input")
	ErrWeakSecret         = errors.New("jwt secret must have at least 32 bytes and must not be the example value")
	ErrUserExists         = errors.New("user already exists")
	ErrUserNotFound       = errors.New("user not found")
	ErrLastAdmin          = errors.New("the last admin cannot be deleted")
	ErrRoleExists         = errors.New("role already exists")
	ErrRoleNotFound       = errors.New("role not found")
	ErrPermissionNotFound = errors.New("permission not found")
	ErrPermissionDenied   = errors.New("permission denied")
)

const (
	minSecretLength   = 32
	exampleSecretPart = "change-me"
	maxNameLength     = 255
)

// User is an account of the broker, the API and the admin panel.
type User struct {
	Username     string       `json:"username"`
	PasswordHash string       `json:"-"` // empty for a user that logs in through OAuth2
	TokenEpoch   string       `json:"-"` // changes when all tokens of the user must end
	IsAdmin      bool         `json:"is_admin"`
	Permissions  []Permission `json:"permissions"`
	Roles        []string     `json:"roles"`
	CreatedAt    time.Time    `json:"created_at"`
	LastLogin    time.Time    `json:"last_login,omitzero"`
}

func (u User) clone() User {
	u.Permissions = slices.Clone(u.Permissions)
	u.Roles = slices.Clone(u.Roles)
	return u
}

// NewUser is the input of CreateUser.
type NewUser struct {
	Username string
	Password string
	IsAdmin  bool
}

// Auth answers who a client is and what it may do. Reads come from memory, because every
// message needs one. Changes go to the store first and to memory when the store accepted them.
type Auth struct {
	secret   []byte
	store    Store // nil keeps everything in memory only
	oauth2   *OAuth2Provider
	onChange func(username string)
	rbac     bool
	role     string // default role of new users

	writeMu sync.Mutex // one change at a time, held during the store call

	mu      sync.RWMutex // protects the maps, never held during a store call
	users   map[string]User
	roles   map[string]Role
	apiKeys map[string]APIKey // by hash
}

// New creates the service. A nil store keeps users in memory, which only tests want.
func New(secret string, store Store) (*Auth, error) {
	if len(secret) < minSecretLength || strings.Contains(secret, exampleSecretPart) {
		return nil, ErrWeakSecret
	}
	return &Auth{
		secret:  []byte(secret),
		store:   store,
		users:   make(map[string]User),
		roles:   make(map[string]Role),
		apiKeys: make(map[string]APIKey),
	}, nil
}

// SetOAuth2Provider turns on OAuth2 logins. Call it before the service is used.
func (a *Auth) SetOAuth2Provider(provider *OAuth2Provider) { a.oauth2 = provider }

// SetRBAC turns role permissions on or off. New users get defaultRole when it is not empty.
// Call it before the service is used.
func (a *Auth) SetRBAC(enabled bool, defaultRole string) { a.rbac, a.role = enabled, defaultRole }

// RBACEnabled reports whether roles grant permissions.
func (a *Auth) RBACEnabled() bool { return a.rbac }

// OnChange registers a function that runs after rights were changed. The username is empty when
// a role changed and any user may be affected. Call it before the service is used.
func (a *Auth) OnChange(f func(username string)) { a.onChange = f }

func (a *Auth) changed(username string) {
	if a.onChange != nil {
		a.onChange(username)
	}
}

// Load reads users, roles and API keys from the store.
func (a *Auth) Load(ctx context.Context) error {
	if a.store == nil {
		return nil
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	users, err := a.store.ListUsers(ctx)
	if err != nil {
		return fmt.Errorf("load users: %w", err)
	}
	roles, err := a.store.ListRoles(ctx)
	if err != nil {
		return fmt.Errorf("load roles: %w", err)
	}
	keys, err := a.store.ListAPIKeys(ctx)
	if err != nil {
		return fmt.Errorf("load api keys: %w", err)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	clear(a.users)
	clear(a.roles)
	clear(a.apiKeys)
	for _, user := range users {
		a.users[user.Username] = user
	}
	for _, role := range roles {
		a.roles[role.Name] = role
	}
	for _, key := range keys {
		a.apiKeys[key.Hash] = key
	}
	return nil
}

// Authenticate checks a login. Every refusal is ErrInvalidCredentials, so that the answer does
// not tell whether the user exists. With OAuth2, the time of the answer and an error of the
// provider can still show that a name has no local password.
func (a *Auth) Authenticate(ctx context.Context, username, password string) (User, error) {
	if username == "" {
		return User{}, ErrInvalidCredentials
	}
	user, err := a.freshUser(ctx, username)
	if err != nil && !errors.Is(err, ErrUserNotFound) {
		return User{}, err
	}
	known := err == nil
	if a.oauth2 != nil && user.PasswordHash == "" { // a local password account never asks the provider
		if a.oauth2.TokenField == TokenFieldUsername {
			return a.authenticateOAuth2(ctx, "", username)
		}
		return a.authenticateOAuth2(ctx, username, password)
	}

	hash := user.PasswordHash
	if hash == "" {
		hash = unknownUserHash()
	}
	matches, err := passwordMatches(ctx, hash, password)
	if err != nil {
		return User{}, err
	}
	if !known || user.PasswordHash == "" || !matches {
		return User{}, ErrInvalidCredentials
	}
	return a.recordLogin(ctx, user)
}

// freshUser reads the user from the store, because "gomqtt user create" may have added it while
// the broker runs.
func (a *Auth) freshUser(ctx context.Context, username string) (User, error) {
	if validateName(username) != nil { // no user can have it, and PostgreSQL refuses some of these
		return User{}, ErrUserNotFound
	}
	if a.store == nil {
		return a.User(username)
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	user, err := a.store.GetUser(ctx, username)
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case errors.Is(err, ErrUserNotFound):
		delete(a.users, username)
		return User{}, err
	case err != nil:
		return User{}, fmt.Errorf("load user: %w", err)
	}
	a.users[username] = user
	return user.clone(), nil
}

func (a *Auth) recordLogin(ctx context.Context, user User) (User, error) {
	user.LastLogin = time.Now().UTC()
	if a.store != nil {
		if err := a.store.RecordLogin(ctx, user); err != nil {
			return User{}, fmt.Errorf("record login: %w", err)
		}
	}
	a.update(user.Username, func(u *User) { u.LastLogin = user.LastLogin })
	return user, nil
}

// update changes the user in memory. It does nothing when the user is gone.
func (a *Auth) update(username string, change func(*User)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	user, ok := a.users[username]
	if !ok {
		return
	}
	user = user.clone() // readers may still hold the old slices
	change(&user)
	a.users[username] = user
}

// CreateUser adds a user that logs in with a password.
func (a *Auth) CreateUser(ctx context.Context, input NewUser) (User, error) {
	if err := validateName(input.Username); err != nil {
		return User{}, err
	}
	hash, err := HashPassword(input.Password)
	if err != nil {
		return User{}, err
	}
	return a.addUser(ctx, User{Username: input.Username, PasswordHash: hash, IsAdmin: input.IsAdmin})
}

func (a *Auth) addUser(ctx context.Context, user User) (User, error) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if _, err := a.User(user.Username); err == nil {
		return User{}, ErrUserExists
	}
	user.TokenEpoch = rand.Text()
	user.CreatedAt = time.Now().UTC()
	user.Permissions, user.Roles = []Permission{}, []string{}
	if a.rbac && a.role != "" {
		if _, err := a.Role(a.role); err != nil {
			return User{}, fmt.Errorf("default role %q: %w", a.role, err)
		}
		user.Roles = append(user.Roles, a.role)
	}
	if a.store != nil {
		if err := a.store.CreateUser(ctx, user); err != nil {
			return User{}, fmt.Errorf("create user: %w", err)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.users[user.Username] = user
	return user.clone(), nil
}

// SetPassword changes the password and ends every token of the user.
func (a *Auth) SetPassword(ctx context.Context, username, password string) error {
	hash, err := HashPassword(password)
	if err != nil {
		return err
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	user, err := a.User(username)
	if err != nil {
		return err
	}
	user.PasswordHash, user.TokenEpoch = hash, rand.Text()
	if a.store != nil {
		if err := a.store.UpdatePassword(ctx, user); err != nil {
			return fmt.Errorf("update password: %w", err)
		}
	}
	a.update(username, func(u *User) { u.PasswordHash, u.TokenEpoch = user.PasswordHash, user.TokenEpoch })
	return nil
}

// DeleteUser removes the user with everything that belongs to it.
func (a *Auth) DeleteUser(ctx context.Context, username string) error {
	if err := a.deleteUser(ctx, username); err != nil {
		return err
	}
	a.changed(username)
	return nil
}

func (a *Auth) deleteUser(ctx context.Context, username string) error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	user, err := a.User(username)
	if err != nil {
		return err
	}
	if user.IsAdmin && !slices.ContainsFunc(a.Users(), func(u User) bool { return u.IsAdmin && u.Username != username }) {
		return ErrLastAdmin
	}
	if a.store != nil {
		if err := a.store.DeleteUser(ctx, username); err != nil {
			return fmt.Errorf("delete user: %w", err)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.users, username)
	maps.DeleteFunc(a.apiKeys, func(_ string, k APIKey) bool { return k.Username == username })
	return nil
}

// User returns a copy of the user.
func (a *Auth) User(username string) (User, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	user, ok := a.users[username]
	if !ok {
		return User{}, ErrUserNotFound
	}
	return user.clone(), nil
}

// Users returns copies of all users, sorted by name.
func (a *Auth) Users() []User {
	a.mu.RLock()
	defer a.mu.RUnlock()
	users := make([]User, 0, len(a.users))
	for _, name := range slices.Sorted(maps.Keys(a.users)) {
		users = append(users, a.users[name].clone())
	}
	return users
}

// SetPermission grants a permission. An existing pattern gets the new level.
func (a *Auth) SetPermission(ctx context.Context, username string, permission Permission) error {
	if err := permission.Validate(); err != nil {
		return err
	}
	err := a.changeUser(username, func() error {
		if a.store == nil {
			return nil
		}
		return a.store.SavePermission(ctx, username, permission)
	}, func(u *User) {
		if i := indexPattern(u.Permissions, permission.TopicPattern); i >= 0 {
			u.Permissions[i] = permission
			return
		}
		u.Permissions = append(u.Permissions, permission)
	})
	if err != nil {
		return fmt.Errorf("set permission: %w", err)
	}
	return nil
}

// RemovePermission takes a permission back.
func (a *Auth) RemovePermission(ctx context.Context, username, topicPattern string) error {
	err := a.changeUser(username, func() error {
		user, err := a.User(username)
		if err != nil {
			return err
		}
		if indexPattern(user.Permissions, topicPattern) < 0 {
			return ErrPermissionNotFound
		}
		if a.store == nil {
			return nil
		}
		return a.store.DeletePermission(ctx, username, topicPattern)
	}, func(u *User) {
		u.Permissions = slices.DeleteFunc(u.Permissions, func(p Permission) bool { return p.TopicPattern == topicPattern })
	})
	if err != nil {
		return fmt.Errorf("remove permission: %w", err)
	}
	return nil
}

func indexPattern(permissions []Permission, pattern string) int {
	return slices.IndexFunc(permissions, func(p Permission) bool { return p.TopicPattern == pattern })
}

// changeUser runs persist, applies the change to memory and tells the broker about it.
func (a *Auth) changeUser(username string, persist func() error, apply func(*User)) error {
	err := func() error {
		a.writeMu.Lock()
		defer a.writeMu.Unlock()
		if _, err := a.User(username); err != nil {
			return err
		}
		if err := persist(); err != nil {
			return err
		}
		a.update(username, apply)
		return nil
	}()
	if err != nil {
		return err
	}
	a.changed(username) // outside writeMu: the broker asks back
	return nil
}

func validateName(name string) error {
	if name == "" || len(name) > maxNameLength || !utf8.ValidString(name) ||
		strings.ContainsFunc(name, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) {
		return fmt.Errorf("%w: a name has 1 to %d bytes and no spaces or control characters", ErrInvalidInput, maxNameLength)
	}
	return nil
}
