package auth

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

const (
	testSecret   = "0123456789abcdef0123456789abcdef"
	testPassword = "correct horse"
)

func TestMain(m *testing.M) {
	hashCost = bcrypt.MinCost
	m.Run()
}

// cheapHash makes a hash without the length rules of HashPassword.
func cheapHash(t testing.TB, password string) string {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	return string(hash)
}

func newAuth(t testing.TB, store Store) *Auth {
	t.Helper()
	a, err := New(testSecret, store)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func addUser(t testing.TB, a *Auth, name string, admin bool) {
	t.Helper()
	if _, err := a.addUser(t.Context(), User{Username: name, IsAdmin: admin, PasswordHash: cheapHash(t, testPassword)}); err != nil {
		t.Fatal(err)
	}
}

func grant(t testing.TB, a *Auth, name, pattern string, level AccessLevel) {
	t.Helper()
	if err := a.SetPermission(t.Context(), name, Permission{pattern, level}); err != nil {
		t.Fatal(err)
	}
}

func TestNewRefusesWeakSecrets(t *testing.T) {
	for _, secret := range []string{"", "change-me-in-production", "change-me-in-production-change-me-in-production", strings.Repeat("a", 31)} {
		if _, err := New(secret, nil); !errors.Is(err, ErrWeakSecret) {
			t.Errorf("New(%q) = %v, want ErrWeakSecret", secret, err)
		}
	}
}

func TestPasswordIsHashedAndChecked(t *testing.T) {
	hashCost = passwordHashCost
	t.Cleanup(func() { hashCost = bcrypt.MinCost })
	a := newAuth(t, nil)
	if _, err := a.CreateUser(t.Context(), NewUser{Username: "ann", Password: testPassword}); err != nil {
		t.Fatal(err)
	}
	user, _ := a.User("ann")
	if cost, err := bcrypt.Cost([]byte(user.PasswordHash)); err != nil || cost != 12 {
		t.Fatalf("cost = %d, err = %v", cost, err)
	}
	got, err := a.Authenticate(t.Context(), "ann", testPassword)
	if err != nil || got.Username != "ann" || got.LastLogin.IsZero() {
		t.Fatalf("login = %+v, %v", got, err)
	}
	for _, login := range [][2]string{{"ann", "wrong password"}, {"ann", ""}, {"bob", testPassword}, {"", testPassword}, {"", ""}} {
		if _, err := a.Authenticate(t.Context(), login[0], login[1]); !errors.Is(err, ErrInvalidCredentials) {
			t.Errorf("Authenticate(%q, %q) = %v", login[0], login[1], err)
		}
	}
}

func TestCreateUserRefusesBadInput(t *testing.T) {
	a := newAuth(t, nil)
	for _, in := range []NewUser{
		{Username: "", Password: testPassword},
		{Username: "a b", Password: testPassword},
		{Username: "a\x00", Password: testPassword},
		{Username: strings.Repeat("a", 256), Password: testPassword},
		{Username: "ann", Password: "short"},
		{Username: "ann", Password: strings.Repeat("a", 73)},
	} {
		if _, err := a.CreateUser(t.Context(), in); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("CreateUser(%+v) = %v", in, err)
		}
	}
	addUser(t, a, "ann", false)
	if _, err := a.addUser(t.Context(), User{Username: "ann"}); !errors.Is(err, ErrUserExists) {
		t.Errorf("second user: %v", err)
	}
}

// PostgreSQL answers such a name with an error, which looked like an outage of the database.
func TestImpossibleNamesDoNotReachTheStore(t *testing.T) {
	store := newFakeStore()
	a := newAuth(t, store)
	store.down = true
	for _, name := range []string{"a\x00", "\xff", strings.Repeat("a", 256)} {
		if _, err := a.Authenticate(t.Context(), name, testPassword); !errors.Is(err, ErrInvalidCredentials) {
			t.Errorf("Authenticate(%.5q) = %v", name, err)
		}
	}
}

// A user without a password must not log in with an empty one.
func TestUserWithoutPasswordCannotLogIn(t *testing.T) {
	a := newAuth(t, nil)
	if _, err := a.addUser(t.Context(), User{Username: "sso"}); err != nil {
		t.Fatal(err)
	}
	for _, password := range []string{"", testPassword} {
		if _, err := a.Authenticate(t.Context(), "sso", password); !errors.Is(err, ErrInvalidCredentials) {
			t.Errorf("password %q: %v", password, err)
		}
	}
}

func TestReturnedUserIsACopy(t *testing.T) {
	a := newAuth(t, nil)
	addUser(t, a, "ann", false)
	grant(t, a, "ann", "a", Read)
	user, _ := a.User("ann")
	user.IsAdmin = true
	user.Permissions[0].TopicPattern = "#"
	if a.AuthorizeSubscribe("ann", "c", "#") == nil {
		t.Fatal("a caller changed the rights of the user")
	}
}

func TestAuthorize(t *testing.T) {
	a := newAuth(t, nil)
	a.SetRBAC(true, "")
	addUser(t, a, "root", true)
	addUser(t, a, "ann", false)
	addUser(t, a, "x/y", false)
	grant(t, a, "ann", "r/+", Read)
	grant(t, a, "ann", "w/#", Write)
	grant(t, a, "ann", "own/{username}/#", ReadWrite)
	grant(t, a, "ann", "dev/{client_id}", ReadWrite)
	grant(t, a, "x/y", "own/{username}/#", ReadWrite)
	if err := a.CreateRole(t.Context(), "op", "", []Permission{{"role/#", ReadWrite}}); err != nil {
		t.Fatal(err)
	}
	if err := a.AssignRole(t.Context(), "ann", "op"); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		user, client, target string
		write, want          bool
	}{
		{"root", "c", "any", true, true},
		{"root", "c", "#", false, true},
		{"nobody", "c", "r/1", false, false},
		{"", "c", "r/1", false, false},
		{"ann", "c", "r/1", false, true},
		{"ann", "c", "r/1", true, false},
		{"ann", "c", "r/#", false, false}, // wider than r/+
		{"ann", "c", "$share/g/r/1", false, true},
		{"ann", "c", "$share/g/other", false, false},
		{"ann", "c", "w/1", true, true},
		{"ann", "c", "w/1", false, false},
		{"ann", "c", "own/ann/x", true, true},
		{"ann", "c", "own/root/x", true, false},
		{"x/y", "c", "own/x/y/z", true, false}, // a value with a slash is refused
		{"ann", "dev1", "dev/dev1", true, true},
		{"ann", "+", "dev/other", false, false},
		{"ann", "+", "dev/+", false, false},
		{"ann", "#", "dev/#", false, false},
		{"ann", "", "dev/", true, false},
		{"ann", "c", "role/x", true, true},
	}
	for _, tt := range tests {
		check := a.AuthorizeSubscribe
		if tt.write {
			check = a.AuthorizePublish
		}
		if got := check(tt.user, tt.client, tt.target) == nil; got != tt.want {
			t.Errorf("user %q client %q target %q write %v: allowed = %v, want %v", tt.user, tt.client, tt.target, tt.write, got, tt.want)
		}
	}

	if err := a.CreateRole(t.Context(), AnonymousRole, "", []Permission{{"open/#", Read}}); err != nil {
		t.Fatal(err)
	}
	if a.AuthorizeSubscribe("", "c", "open/x") != nil || a.AuthorizePublish("", "c", "open/x") == nil ||
		a.AuthorizeSubscribe("nobody", "c", "open/x") == nil {
		t.Error("the anonymous role must give its rights to anonymous clients only")
	}

	a.SetRBAC(false, "")
	if a.AuthorizeSubscribe("", "c", "open/x") == nil {
		t.Error("the anonymous role grants although RBAC is off")
	}
	if a.AuthorizePublish("ann", "c", "role/x") == nil {
		t.Error("a role grants although RBAC is off")
	}
}

func TestPermissionLevelIsReplacedAndRemoved(t *testing.T) {
	a := newAuth(t, nil)
	addUser(t, a, "ann", false)
	var changes []string
	a.OnChange(func(name string) { changes = append(changes, name) })
	grant(t, a, "ann", "a", ReadWrite)
	grant(t, a, "ann", "a", Read)
	if a.AuthorizePublish("ann", "c", "a") == nil {
		t.Error("the old write level is still active")
	}
	if err := a.RemovePermission(t.Context(), "ann", "a"); err != nil {
		t.Fatal(err)
	}
	if err := a.RemovePermission(t.Context(), "ann", "a"); !errors.Is(err, ErrPermissionNotFound) {
		t.Errorf("second removal: %v", err)
	}
	if !slices.Equal(changes, []string{"ann", "ann", "ann"}) {
		t.Errorf("changes = %q", changes)
	}
	for _, p := range []Permission{{"a/#/b", Read}, {"", Read}, {"$share/g/a", Read}, {"a", "1"}, {"a", ""}} {
		if err := a.SetPermission(t.Context(), "ann", p); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("SetPermission(%+v) = %v", p, err)
		}
	}
	if err := a.SetPermission(t.Context(), "bob", Permission{"a", Read}); !errors.Is(err, ErrUserNotFound) {
		t.Errorf("unknown user: %v", err)
	}
}

func TestRoles(t *testing.T) {
	ctx := t.Context()
	a := newAuth(t, nil)
	a.SetRBAC(true, "")
	if err := a.LoadRolesFromFile(ctx, "../config/roles.json"); err != nil {
		t.Fatal(err)
	}
	if len(a.Roles()) != 5 {
		t.Fatalf("roles = %d", len(a.Roles()))
	}
	if err := a.UpdateRole(ctx, "user", "edited", []Permission{{"only", Read}}); err != nil {
		t.Fatal(err)
	}
	if err := a.LoadRolesFromFile(ctx, "../config/roles.json"); err != nil {
		t.Fatal(err)
	}
	if role, _ := a.Role("user"); role.Description != "edited" || len(role.Permissions) != 1 {
		t.Error("the file overwrote an edited role")
	}
	if err := a.CreateRole(ctx, "user", "", nil); !errors.Is(err, ErrRoleExists) {
		t.Errorf("CreateRole = %v", err)
	}
	if err := a.UpdateRole(ctx, "none", "", nil); !errors.Is(err, ErrRoleNotFound) {
		t.Errorf("UpdateRole = %v", err)
	}

	a.SetRBAC(true, "user")
	addUser(t, a, "ann", false)
	if roles, err := a.UserRoles("ann"); err != nil || len(roles) != 1 || roles[0].Name != "user" {
		t.Fatalf("default role: %v, %v", roles, err)
	}
	if err := a.DeleteRole(ctx, "user"); err != nil {
		t.Fatal(err)
	}
	if user, _ := a.User("ann"); len(user.Roles) != 0 {
		t.Errorf("deleted role is still assigned: %v", user.Roles)
	}
	if err := a.AssignRole(ctx, "ann", "user"); !errors.Is(err, ErrRoleNotFound) {
		t.Errorf("AssignRole = %v", err)
	}
	if err := a.UnassignRole(ctx, "ann", "user"); !errors.Is(err, ErrRoleNotFound) {
		t.Errorf("UnassignRole = %v", err)
	}
}

func TestTokenFollowsTheCurrentUser(t *testing.T) {
	ctx := t.Context()
	a := newAuth(t, nil)
	addUser(t, a, "root", true)
	addUser(t, a, "ann", true)
	token, err := a.IssueToken("ann", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if user, err := a.AuthenticateToken(token); err != nil || user.Username != "ann" {
		t.Fatalf("token: %+v, %v", user, err)
	}
	if err := a.DeleteUser(ctx, "ann"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.AuthenticateToken(token); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("token of a deleted user: %v", err)
	}
	addUser(t, a, "ann", false)
	if _, err := a.AuthenticateToken(token); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("token of an earlier user with the same name: %v", err)
	}
	token, _ = a.IssueToken("ann", time.Hour)
	if err := a.SetPassword(ctx, "ann", "another password"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.AuthenticateToken(token); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("token from before the password change: %v", err)
	}
}

func TestTokenIsRefused(t *testing.T) {
	a := newAuth(t, nil)
	addUser(t, a, "ann", false)
	user, _ := a.User("ann")
	good := func() claims {
		return claims{Epoch: user.TokenEpoch, RegisteredClaims: jwt.RegisteredClaims{
			Subject: "ann", Issuer: tokenIssuer, Audience: jwt.ClaimStrings{tokenAudience},
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		}}
	}
	sign := func(method jwt.SigningMethod, key any, change func(*claims)) string {
		c := good()
		change(&c)
		token, err := jwt.NewWithClaims(method, c).SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	same := func(*claims) {}
	if _, err := a.AuthenticateToken(sign(jwt.SigningMethodHS256, []byte(testSecret), same)); err != nil {
		t.Fatalf("control token: %v", err)
	}
	for name, token := range map[string]string{
		"garbage":    "x.y.z",
		"empty":      "",
		"none":       sign(jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, same),
		"other hmac": sign(jwt.SigningMethodHS512, []byte(testSecret), same),
		"other key":  sign(jwt.SigningMethodHS256, []byte(strings.Repeat("b", 32)), same),
		"expired": sign(jwt.SigningMethodHS256, []byte(testSecret), func(c *claims) {
			c.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Minute))
		}),
		"no expiry": sign(jwt.SigningMethodHS256, []byte(testSecret), func(c *claims) { c.ExpiresAt = nil }),
		"issuer":    sign(jwt.SigningMethodHS256, []byte(testSecret), func(c *claims) { c.Issuer = "x" }),
		"audience":  sign(jwt.SigningMethodHS256, []byte(testSecret), func(c *claims) { c.Audience = nil }),
	} {
		if _, err := a.AuthenticateToken(token); !errors.Is(err, ErrInvalidToken) {
			t.Errorf("%s token: %v", name, err)
		}
	}
}

func TestLastAdminStays(t *testing.T) {
	a := newAuth(t, nil)
	addUser(t, a, "root", true)
	addUser(t, a, "ann", false)
	if err := a.DeleteUser(t.Context(), "root"); !errors.Is(err, ErrLastAdmin) {
		t.Fatalf("DeleteUser = %v", err)
	}
	if err := a.DeleteUser(t.Context(), "ann"); err != nil {
		t.Fatal(err)
	}
	if err := a.DeleteUser(t.Context(), "ann"); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("second delete = %v", err)
	}
}

func TestAPIKeys(t *testing.T) {
	ctx := t.Context()
	a := newAuth(t, nil)
	addUser(t, a, "ann", false)
	secret, key, err := a.CreateAPIKey(ctx, "ann", "ci", 0)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(key.Hash, secret) || key.Hash == "" {
		t.Error("the key is stored in clear")
	}
	if user, err := a.AuthenticateAPIKey(secret); err != nil || user.Username != "ann" {
		t.Fatalf("key: %+v, %v", user, err)
	}
	if _, err := a.AuthenticateAPIKey(key.Hash); !errors.Is(err, ErrInvalidAPIKey) {
		t.Errorf("the stored hash works as a key: %v", err)
	}
	short, _, _ := a.CreateAPIKey(ctx, "ann", "", time.Nanosecond)
	time.Sleep(time.Millisecond)
	if _, err := a.AuthenticateAPIKey(short); !errors.Is(err, ErrInvalidAPIKey) {
		t.Errorf("expired key: %v", err)
	}
	if err := a.RevokeAPIKey(ctx, key.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := a.AuthenticateAPIKey(secret); !errors.Is(err, ErrInvalidAPIKey) {
		t.Errorf("revoked key: %v", err)
	}
	if err := a.RevokeAPIKey(ctx, key.ID); !errors.Is(err, ErrInvalidAPIKey) {
		t.Errorf("second revoke: %v", err)
	}
	if _, _, err := a.CreateAPIKey(ctx, "bob", "", 0); !errors.Is(err, ErrUserNotFound) {
		t.Errorf("unknown user: %v", err)
	}
}

func TestCanceledLoginStops(t *testing.T) {
	a := newAuth(t, nil)
	addUser(t, a, "ann", false)
	for range cap(bcryptSlots) {
		bcryptSlots <- struct{}{}
	}
	defer func() {
		for range cap(bcryptSlots) {
			<-bcryptSlots
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := a.Authenticate(ctx, "ann", testPassword); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}
