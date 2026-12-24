package auth

import (
	"fmt"
	"testing"
	"time"
)

func BenchmarkAuthorizePublish(b *testing.B) {
	a := newAuth(b, nil)
	addUser(b, a, "ann", false)
	for i := range 20 {
		grant(b, a, "ann", fmt.Sprintf("site/%d/{username}/#", i), ReadWrite)
	}
	for b.Loop() {
		if err := a.AuthorizePublish("ann", "c", "site/19/ann/temperature"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAuthenticateToken(b *testing.B) {
	a := newAuth(b, nil)
	addUser(b, a, "ann", false)
	token, err := a.IssueToken("ann", time.Hour)
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if _, err := a.AuthenticateToken(token); err != nil {
			b.Fatal(err)
		}
	}
}
