package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/auth"
)

// The tests write to and empty these databases. Use throwaway containers.
var backends = []struct {
	name, env string
	open      func(context.Context, string) (*Store, error)
}{
	{"postgres", "GOMQTT_TEST_POSTGRES", OpenPostgres},
	{"mysql", "GOMQTT_TEST_MYSQL", OpenMySQL},
}

// The first sessionTables of tables belong to the sessions.
const sessionTables = 4

var tables = []string{
	"gomqtt_session_wills", "gomqtt_session_messages", "gomqtt_session_subscriptions", "gomqtt_sessions",
	"gomqtt_audit_logs", "gomqtt_clients", "gomqtt_retained", "gomqtt_messages", "gomqtt_api_keys",
	"gomqtt_user_roles", "gomqtt_role_permissions", "gomqtt_roles", "gomqtt_permissions", "gomqtt_users",
}

// onEachBackend runs the same test on both databases, on empty tables.
func onEachBackend(t *testing.T, test func(t *testing.T, s *Store)) {
	for _, backend := range backends {
		t.Run(backend.name, func(t *testing.T) {
			dsn := os.Getenv(backend.env)
			if dsn == "" {
				t.Skipf("%s is not set", backend.env)
			}
			s, err := backend.open(t.Context(), dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			for _, table := range tables {
				if _, err := s.db.ExecContext(t.Context(), "DELETE FROM "+table); err != nil {
					t.Fatal(err)
				}
			}
			test(t, s)
		})
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t *testing.T, what string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Errorf("%s: err = %v, want %v", what, got, want)
	}
}

func now() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }

func TestMigrateFromTwoBrokersAtOnce(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		for _, table := range append(tables, "gomqtt_schema_migrations") {
			_, err := s.db.ExecContext(t.Context(), "DROP TABLE "+table)
			must(t, err)
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if err := s.migrate(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()

		_, err := s.exec(t.Context(), s.db, "INSERT INTO gomqtt_schema_migrations (version, applied_at) VALUES (?, ?)", "29990101_01_future", now())
		must(t, err)
		wantErr(t, "newer schema", s.migrate(t.Context()), ErrNewerSchema)
		_, err = s.exec(t.Context(), s.db, "DELETE FROM gomqtt_schema_migrations WHERE version = ?", "29990101_01_future")
		must(t, err)
	})
}

func TestMessages(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx, start := t.Context(), now()
		topics := []string{"a", "a/b", "a/b/c", "A/b", "a/b ", "ab", "a.b/x", "$SYS/x", "a/çay", strings.Repeat("long/", 1000)}
		var messages []Message
		for i, name := range topics {
			messages = append(messages, Message{Topic: name, Payload: []byte{0, 0xff, byte(i)}, QoS: byte(i % 3), ClientID: "c1", Timestamp: start.Add(time.Duration(i) * time.Second)})
		}
		messages[0].Payload, messages[0].Retained, messages[0].ClientID = nil, true, "c2"
		messages[1].ExpiresAt = start.Add(-time.Hour)
		must(t, s.StoreMessages(ctx, messages))
		must(t, s.StoreMessages(ctx, nil))

		for filter, want := range map[string]int{
			"": 10, "a": 1, "a/b": 1, "a/+": 3, "a/#": 5, "+/b": 2, "#": 9, "+": 2, "$SYS/#": 1, "a.b/#": 1, "$share/g/a/b": 1, messages[9].Topic: 1,
		} {
			page, err := s.GetMessages(ctx, MessageQuery{Topic: filter})
			if err != nil || len(page.Messages) != want || page.TotalCount != want {
				t.Errorf("filter %.20q: %d of %d messages, err %v, want %d", filter, len(page.Messages), page.TotalCount, err, want)
			}
		}
		if _, err := s.GetMessages(ctx, MessageQuery{Topic: "a/#/b"}); err == nil {
			t.Error("invalid filter accepted")
		}

		page, err := s.GetMessages(ctx, MessageQuery{ClientID: "c2"})
		must(t, err)
		if m := page.Messages[0]; m.Topic != "a" || len(m.Payload) != 0 || !m.Retained || !m.Timestamp.Equal(start) || !m.ExpiresAt.IsZero() {
			t.Errorf("message = %+v", m)
		}
		page, err = s.GetMessages(ctx, MessageQuery{FromTimestamp: start.Add(2 * time.Second), ToTimestamp: start.Add(4 * time.Second), Limit: 2})
		must(t, err)
		if page.TotalCount != 3 || len(page.Messages) != 2 || !page.HasMore || page.NextOffset != 2 || page.Messages[0].Topic != "a/b " {
			t.Errorf("page = %+v", page)
		}
		page, err = s.GetMessages(ctx, MessageQuery{FromTimestamp: start.Add(2 * time.Second), ToTimestamp: start.Add(4 * time.Second), Limit: 2, Offset: 2})
		must(t, err)
		if len(page.Messages) != 1 || page.HasMore {
			t.Errorf("last page = %+v", page)
		}

		n, err := s.DeleteExpiredMessages(ctx, start)
		if err != nil || n != 1 {
			t.Errorf("expired = %d, %v", n, err)
		}
	})
}

func TestLargeBatchAndPageLimit(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		messages := make([]Message, 2*insertChunk+1)
		for i := range messages {
			messages[i] = Message{Topic: "t", Timestamp: now()}
		}
		must(t, s.StoreMessages(t.Context(), messages))
		page, err := s.GetMessages(t.Context(), MessageQuery{Limit: 1_000_000})
		must(t, err)
		if page.TotalCount != len(messages) || len(page.Messages) != MaxPageSize {
			t.Errorf("total %d, page %d", page.TotalCount, len(page.Messages))
		}
		messages[insertChunk].QoS = 9
		if s.StoreMessages(t.Context(), messages) == nil {
			t.Error("QoS 9 accepted")
		}
		page, err = s.GetMessages(t.Context(), MessageQuery{})
		must(t, err)
		if page.TotalCount != len(messages) {
			t.Errorf("a failed batch left %d rows", page.TotalCount-len(messages))
		}
	})
}

func TestRetained(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		long, until := strings.Repeat("x", 60_000), now().Add(time.Hour)
		for _, m := range []Message{
			{Topic: "a/b", Payload: []byte("old"), Timestamp: now()},
			{Topic: "a/b", Payload: []byte("new"), QoS: 1, ClientID: "c", Timestamp: now(), Properties: []byte{3, 0, 0xff}, ValidUntil: until},
			{Topic: "A/b", Payload: []byte("other case"), Timestamp: now()},
			{Topic: long, Payload: []byte("long"), Timestamp: now(), Properties: []byte{1, 1}, ValidUntil: until},
			{Topic: long, Payload: []byte("long"), Timestamp: now()},
		} {
			must(t, s.SaveRetained(ctx, m))
		}
		must(t, s.DeleteRetained(ctx, "A/b"))
		must(t, s.DeleteRetained(ctx, "missing"))
		messages, err := s.ListRetained(ctx)
		must(t, err)
		got := map[string]Message{}
		for _, m := range messages {
			got[m.Topic] = m
		}
		if len(got) != 2 || string(got["a/b"].Payload) != "new" || got["a/b"].QoS != 1 || !got["a/b"].Retained || string(got[long].Payload) != "long" {
			t.Errorf("retained: %d messages, a/b = %+v", len(got), got["a/b"])
		}
		if m := got["a/b"]; string(m.Properties) != "\x03\x00\xff" || !m.ValidUntil.Equal(until) {
			t.Errorf("properties %x, valid until %v", m.Properties, m.ValidUntil)
		}
		if m := got[long]; len(m.Properties) != 0 || !m.ValidUntil.IsZero() {
			t.Errorf("the older message left properties %x, valid until %v", m.Properties, m.ValidUntil)
		}
	})
}

func TestClients(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx, at := t.Context(), now()
		_, err := s.GetClientInfo(ctx, "c")
		wantErr(t, "unknown client", err, ErrNotFound)
		want := ClientInfo{ClientID: "c", Username: "ann", Connected: true, ConnectTime: at, LastSeen: at}
		must(t, s.SaveClient(ctx, ClientInfo{ClientID: "c", ConnectTime: at, LastSeen: at}))
		must(t, s.SaveClient(ctx, want))
		got, err := s.GetClientInfo(ctx, "c")
		must(t, err)
		if got.Username != "ann" || !got.Connected || !got.ConnectTime.Equal(at) {
			t.Errorf("client = %+v", got)
		}
		must(t, s.DisconnectAllClients(ctx))
		if got, err := s.GetClientInfo(ctx, "c"); err != nil || got.Connected {
			t.Errorf("after restart: %+v, %v", got, err)
		}
	})
}

func TestAuditLogs(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx, at := t.Context(), now()
		for i := range 5 {
			must(t, s.LogAction(ctx, AuditLog{
				ActionType: []string{"create", "delete"}[i%2], Username: "ann", EntityType: "user", EntityID: fmt.Sprint(i),
				Details: json.RawMessage(fmt.Sprintf(`{"n": %d}`, i)), IPAddress: "::1", Timestamp: at.Add(time.Duration(i) * time.Second),
			}))
		}
		must(t, s.LogAction(ctx, AuditLog{ActionType: "login", Timestamp: at}))

		page, err := s.GetAuditLogs(ctx, AuditLogQuery{ActionType: "create", Username: "ann", EntityType: "user", FromTimestamp: at.Add(time.Second), ToTimestamp: at.Add(time.Minute), Limit: 1})
		must(t, err)
		if page.TotalCount != 2 || !page.HasMore || page.Logs[0].EntityID != "4" || !strings.Contains(string(page.Logs[0].Details), "4") {
			t.Errorf("page = %+v", page)
		}
		page, err = s.GetAuditLogs(ctx, AuditLogQuery{EntityID: "2"})
		must(t, err)
		if page.TotalCount != 1 {
			t.Errorf("by entity: %d", page.TotalCount)
		}
		page, err = s.GetAuditLogs(ctx, AuditLogQuery{ActionType: "login"})
		must(t, err)
		if string(page.Logs[0].Details) != "{}" {
			t.Errorf("empty details = %q", page.Logs[0].Details)
		}
	})
}

// Such text can never be stored, so a search for it finds nothing. It is not a database error.
func TestSearchForImpossibleText(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		must(t, s.StoreMessages(ctx, []Message{{Topic: "a", ClientID: "c", Timestamp: now()}}))
		must(t, s.LogAction(ctx, AuditLog{ActionType: "login", Timestamp: now()}))
		for _, bad := range []string{"\x00", "\xff"} {
			messages, err := s.GetMessages(ctx, MessageQuery{ClientID: bad})
			if err != nil || messages.TotalCount != 0 {
				t.Errorf("messages of client %q: %d, %v", bad, messages.TotalCount, err)
			}
			for _, q := range []AuditLogQuery{{ActionType: bad}, {Username: bad}, {EntityType: bad}, {EntityID: bad}} {
				if page, err := s.GetAuditLogs(ctx, q); err != nil || page.TotalCount != 0 {
					t.Errorf("audit %+v: %d, %v", q, page.TotalCount, err)
				}
			}
			_, err = s.GetClientInfo(ctx, bad)
			wantErr(t, "client", err, ErrNotFound)
		}
	})
}

func TestUsersRolesAndKeys(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx, at := t.Context(), now()
		_, err := s.GetUser(ctx, "ann")
		wantErr(t, "unknown user", err, auth.ErrUserNotFound)
		must(t, s.SaveRole(ctx, auth.Role{Name: "op", Description: "old", CreatedAt: at, UpdatedAt: at, Permissions: []auth.Permission{{TopicPattern: "x", AccessLevel: auth.Read}}}))
		ann := auth.User{Username: "ann", PasswordHash: "hash", TokenEpoch: "e1", IsAdmin: true, CreatedAt: at, Roles: []string{"op"}}
		must(t, s.CreateUser(ctx, ann))
		wantErr(t, "same name", s.CreateUser(ctx, ann), auth.ErrUserExists)
		must(t, s.CreateUser(ctx, auth.User{Username: "Ann", TokenEpoch: "e2", CreatedAt: at}))
		wantErr(t, "unknown role", s.CreateUser(ctx, auth.User{Username: "bob", TokenEpoch: "e", CreatedAt: at, Roles: []string{"none"}}), auth.ErrRoleNotFound)
		_, err = s.GetUser(ctx, "bob")
		wantErr(t, "half created user", err, auth.ErrUserNotFound)

		must(t, s.SavePermission(ctx, "ann", auth.Permission{TopicPattern: "a/#", AccessLevel: auth.Read}))
		must(t, s.SavePermission(ctx, "ann", auth.Permission{TopicPattern: "a/#", AccessLevel: auth.ReadWrite}))
		wantErr(t, "permission of nobody", s.SavePermission(ctx, "bob", auth.Permission{TopicPattern: "a", AccessLevel: auth.Read}), auth.ErrUserNotFound)
		if s.SavePermission(ctx, "ann", auth.Permission{TopicPattern: "a", AccessLevel: "2"}) == nil {
			t.Error("the database accepted level 2")
		}
		must(t, s.AssignRole(ctx, "ann", "op")) // again
		must(t, s.UpdatePassword(ctx, auth.User{Username: "ann", PasswordHash: "h2", TokenEpoch: "e3"}))
		must(t, s.RecordLogin(ctx, auth.User{Username: "ann", LastLogin: at}))
		must(t, s.RecordLogin(ctx, auth.User{Username: "ann", LastLogin: at})) // same value is still a hit
		must(t, s.CreateAPIKey(ctx, auth.APIKey{ID: "k", Hash: "h", Username: "ann", CreatedAt: at, ExpiresAt: at}))
		wantErr(t, "key of nobody", s.CreateAPIKey(ctx, auth.APIKey{ID: "k2", Hash: "h2", Username: "bob", CreatedAt: at}), auth.ErrUserNotFound)

		got, err := s.GetUser(ctx, "ann")
		must(t, err)
		if got.PasswordHash != "h2" || got.TokenEpoch != "e3" || !got.IsAdmin || !got.LastLogin.Equal(at) || !got.CreatedAt.Equal(at) ||
			len(got.Roles) != 1 || len(got.Permissions) != 1 || got.Permissions[0].AccessLevel != auth.ReadWrite {
			t.Errorf("user = %+v", got)
		}
		users, err := s.ListUsers(ctx)
		must(t, err)
		if len(users) != 2 || users[0].Username != "Ann" || users[0].PasswordHash != "" || len(users[0].Permissions) != 0 || len(users[1].Permissions) != 1 {
			t.Errorf("users = %+v", users)
		}
		keys, err := s.ListAPIKeys(ctx)
		must(t, err)
		if len(keys) != 1 || keys[0].Hash != "h" || !keys[0].ExpiresAt.Equal(at) {
			t.Errorf("keys = %+v", keys)
		}

		must(t, s.SaveRole(ctx, auth.Role{Name: "op", Description: "new", CreatedAt: at, UpdatedAt: at, Permissions: []auth.Permission{{TopicPattern: "y", AccessLevel: auth.Write}}}))
		twice := auth.Role{Name: "op", CreatedAt: at, UpdatedAt: at, Permissions: []auth.Permission{{TopicPattern: "z", AccessLevel: auth.Read}, {TopicPattern: "z", AccessLevel: auth.Write}}}
		wantErr(t, "same pattern twice", s.SaveRole(ctx, twice), auth.ErrInvalidInput)
		roles, err := s.ListRoles(ctx)
		must(t, err)
		if len(roles) != 1 || roles[0].Description != "new" || len(roles[0].Permissions) != 1 || roles[0].Permissions[0].TopicPattern != "y" {
			t.Errorf("roles = %+v", roles)
		}

		must(t, s.UnassignRole(ctx, "ann", "op"))
		wantErr(t, "unassign again", s.UnassignRole(ctx, "ann", "op"), auth.ErrRoleNotFound)
		must(t, s.DeletePermission(ctx, "ann", "a/#"))
		wantErr(t, "delete permission again", s.DeletePermission(ctx, "ann", "a/#"), auth.ErrPermissionNotFound)
		must(t, s.AssignRole(ctx, "ann", "op"))
		must(t, s.DeleteRole(ctx, "op"))
		wantErr(t, "delete role again", s.DeleteRole(ctx, "op"), auth.ErrRoleNotFound)
		must(t, s.SavePermission(ctx, "ann", auth.Permission{TopicPattern: "a", AccessLevel: auth.Read}))
		must(t, s.DeleteUser(ctx, "ann"))
		wantErr(t, "delete user again", s.DeleteUser(ctx, "ann"), auth.ErrUserNotFound)
		wantErr(t, "key went with the user", s.DeleteAPIKey(ctx, "k"), auth.ErrInvalidAPIKey)
		wantErr(t, "password of nobody", s.UpdatePassword(ctx, ann), auth.ErrUserNotFound)
	})
}

// Two brokers or the command line may add the same user at the same moment.
func TestParallelCreateUser(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		var wg sync.WaitGroup
		results := make(chan error, 10)
		for range cap(results) {
			wg.Go(func() {
				results <- s.CreateUser(t.Context(), auth.User{Username: "ann", TokenEpoch: "e", CreatedAt: now()})
			})
		}
		wg.Wait()
		close(results)
		created := 0
		for err := range results {
			switch {
			case err == nil:
				created++
			case !errors.Is(err, auth.ErrUserExists):
				t.Error(err)
			}
		}
		if created != 1 {
			t.Errorf("created %d times", created)
		}
	})
}

func TestTransactionRollsBackOnPanic(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		func() {
			defer func() { _ = recover() }()
			_ = s.inTx(t.Context(), func(tx *sql.Tx) error {
				_, err := s.exec(t.Context(), tx, "INSERT INTO gomqtt_users (username, token_epoch, is_admin, created_at) VALUES (?, ?, ?, ?)", "ann", "e", false, now())
				must(t, err)
				panic("test")
			})
		}()
		_, err := s.GetUser(t.Context(), "ann")
		wantErr(t, "after a panic", err, auth.ErrUserNotFound)
	})
}

func TestOpenErrorsHideThePassword(t *testing.T) {
	const password = "not-for-logs"
	for _, open := range []func(context.Context, string) (*Store, error){OpenPostgres, OpenMySQL} {
		for _, dsn := range []string{"host=127.0.0.1 port=x password=" + password, "u:" + password + "@tcp(127.0.0.1", "u:" + password + "@tcp(127.0.0.1:1)/db"} {
			_, err := open(t.Context(), dsn)
			if err == nil {
				t.Fatalf("connected")
			}
			if strings.Contains(err.Error(), password) {
				t.Errorf("the error shows the password")
			}
		}
	}
}

func TestFilterRegexp(t *testing.T) {
	for filter, want := range map[string]string{"#": "^", "a/#": "^a(/|$)", "+/b.c": `^[^/]*/b\.c$`, "+/#": "^[^/]*(/|$)"} {
		if got := filterRegexp(filter); got != want {
			t.Errorf("filterRegexp(%q) = %q, want %q", filter, got, want)
		}
	}
}
