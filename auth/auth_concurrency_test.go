package auth

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOnlyOneOfManyEqualUsersIsCreated(t *testing.T) {
	a := newAuth(t, newFakeStore())
	var created atomic.Int32
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			switch _, err := a.addUser(t.Context(), User{Username: "ann"}); {
			case err == nil:
				created.Add(1)
			case !errors.Is(err, ErrUserExists):
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if created.Load() != 1 {
		t.Fatalf("created %d times", created.Load())
	}
}

// Two admins deleted at the same moment must not leave the broker without one.
func TestParallelDeletesKeepOneAdmin(t *testing.T) {
	a := newAuth(t, newFakeStore())
	for i := range 5 {
		addUser(t, a, fmt.Sprint("admin", i), true)
	}
	var wg sync.WaitGroup
	for i := range 5 {
		wg.Go(func() { _ = a.DeleteUser(t.Context(), fmt.Sprint("admin", i)) })
	}
	wg.Wait()
	if got := len(a.Users()); got != 1 {
		t.Fatalf("%d admins left", got)
	}
}

// Logins and key checks used to write under a read lock.
func TestParallelLoginsChangesAndChecks(t *testing.T) {
	ctx := t.Context()
	a := newAuth(t, newFakeStore())
	addUser(t, a, "root", true)
	addUser(t, a, "ann", false)
	a.OnChange(func(string) { _ = a.AuthorizePublish("ann", "c", "a") }) // the broker asks back
	secret, _, err := a.CreateAPIKey(ctx, "ann", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	token, err := a.IssueToken("ann", time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for range 10 {
				pattern := fmt.Sprint("t", i)
				steps := []error{
					a.SetPermission(ctx, "ann", Permission{pattern, ReadWrite}),
					a.AuthorizePublish("ann", "c", pattern),
					a.RemovePermission(ctx, "ann", pattern),
				}
				_, err := a.Authenticate(ctx, "ann", testPassword)
				steps = append(steps, err)
				_, err = a.AuthenticateAPIKey(secret)
				steps = append(steps, err)
				_, err = a.AuthenticateToken(token)
				steps = append(steps, err)
				if err := errors.Join(steps...); err != nil {
					t.Error(err)
					return
				}
				_ = a.Users()
			}
		})
	}
	wg.Wait()
	if user, _ := a.User("ann"); len(user.Permissions) != 0 {
		t.Errorf("permissions left: %v", user.Permissions)
	}
}
