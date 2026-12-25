package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	tokenIssuer   = "gomqtt"
	tokenAudience = "gomqtt-api" //nolint:gosec // a name, not a secret
	apiKeyPrefix  = "gmq_"
)

type claims struct {
	Epoch string `json:"epoch"`
	jwt.RegisteredClaims
}

// IssueToken creates an API token for the user.
func (a *Auth) IssueToken(username string, lifetime time.Duration) (string, error) {
	user, err := a.User(username)
	if err != nil {
		return "", err
	}
	now := time.Now()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims{
		Epoch: user.TokenEpoch,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   username,
			Issuer:    tokenIssuer,
			Audience:  jwt.ClaimStrings{tokenAudience},
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(lifetime)),
			ID:        rand.Text(),
		},
	})
	signed, err := token.SignedString(a.secret)
	if err != nil {
		return "", fmt.Errorf("sign token: %w", err)
	}
	return signed, nil
}

// AuthenticateToken returns the user as it is now, not as it was when the token was issued. A
// deleted user or a changed password ends the token.
func (a *Auth) AuthenticateToken(token string) (User, error) {
	var c claims
	_, err := jwt.ParseWithClaims(token, &c, func(*jwt.Token) (any, error) { return a.secret, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(tokenIssuer), jwt.WithAudience(tokenAudience), jwt.WithExpirationRequired())
	if err != nil {
		return User{}, ErrInvalidToken
	}
	user, err := a.User(c.Subject)
	if err != nil || user.TokenEpoch != c.Epoch {
		return User{}, ErrInvalidToken
	}
	return user, nil
}

// APIKey lets a program act as a user. The key itself is shown once and never stored.
type APIKey struct {
	ID          string    `json:"id"`
	Hash        string    `json:"-"`
	Username    string    `json:"username"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
	ExpiresAt   time.Time `json:"expires_at,omitzero"` // zero means no end
}

// CreateAPIKey returns the secret key and its record. A lifetime of 0 means no end.
func (a *Auth) CreateAPIKey(ctx context.Context, username, description string, lifetime time.Duration) (string, APIKey, error) {
	if lifetime < 0 {
		return "", APIKey{}, fmt.Errorf("%w: negative lifetime", ErrInvalidInput)
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if _, err := a.User(username); err != nil {
		return "", APIKey{}, err
	}
	secret := apiKeyPrefix + rand.Text() + rand.Text()
	key := APIKey{ID: rand.Text(), Hash: hashKey(secret), Username: username, Description: description, CreatedAt: time.Now().UTC()}
	if lifetime > 0 {
		key.ExpiresAt = key.CreatedAt.Add(lifetime)
	}
	if a.store != nil {
		if err := a.store.CreateAPIKey(ctx, key); err != nil {
			return "", APIKey{}, fmt.Errorf("create api key: %w", err)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.apiKeys[key.Hash] = key
	return secret, key, nil
}

// AuthenticateAPIKey returns the user the key belongs to.
func (a *Auth) AuthenticateAPIKey(secret string) (User, error) {
	a.mu.RLock()
	key, ok := a.apiKeys[hashKey(secret)]
	a.mu.RUnlock()
	if !ok || (!key.ExpiresAt.IsZero() && time.Now().After(key.ExpiresAt)) {
		return User{}, ErrInvalidAPIKey
	}
	user, err := a.User(key.Username)
	if err != nil {
		return User{}, ErrInvalidAPIKey
	}
	return user, nil
}

// RevokeAPIKey ends a key by its ID.
func (a *Auth) RevokeAPIKey(ctx context.Context, id string) error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	hash, ok := a.apiKeyHash(id)
	if !ok {
		return ErrInvalidAPIKey
	}
	if a.store != nil {
		if err := a.store.DeleteAPIKey(ctx, id); err != nil {
			return fmt.Errorf("delete api key: %w", err)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.apiKeys, hash)
	return nil
}

func (a *Auth) apiKeyHash(id string) (string, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for hash, key := range a.apiKeys {
		if key.ID == id {
			return hash, true
		}
	}
	return "", false
}

// hashKey needs no slow hash: the key has 256 random bits, so guessing is not possible.
func hashKey(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}
