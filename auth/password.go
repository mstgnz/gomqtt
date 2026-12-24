package auth

import (
	"context"
	"fmt"
	"runtime"
	"sync"

	"golang.org/x/crypto/bcrypt"
)

const (
	passwordHashCost  = 12
	minPasswordLength = 8
	maxPasswordLength = 72 // bcrypt ignores everything after 72 bytes
)

// hashCost is a variable only because cost 12 takes seconds under the race detector.
var hashCost = passwordHashCost

// bcryptSlots keeps a login flood from taking every CPU.
var bcryptSlots = make(chan struct{}, max(1, runtime.GOMAXPROCS(0)-1))

// unknownUserHash is compared when the user does not exist, so the answer takes the same time.
var unknownUserHash = sync.OnceValue(func() string {
	hash, err := bcrypt.GenerateFromPassword([]byte("no user has this password"), hashCost)
	if err != nil {
		panic(fmt.Sprintf("bcrypt refused a constant password: %v", err))
	}
	return string(hash)
})

// HashPassword checks the length rules and returns a bcrypt hash.
func HashPassword(password string) (string, error) {
	if len(password) < minPasswordLength || len(password) > maxPasswordLength {
		return "", fmt.Errorf("%w: password must have %d to %d bytes", ErrInvalidInput, minPasswordLength, maxPasswordLength)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), hashCost)
	if err != nil {
		return "", fmt.Errorf("hash password: %w", err)
	}
	return string(hash), nil
}

func passwordMatches(ctx context.Context, hash, password string) (bool, error) {
	select {
	case bcryptSlots <- struct{}{}:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	defer func() { <-bcryptSlots }()
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil, nil
}
