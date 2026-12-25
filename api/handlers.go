package api

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/storage"
	"github.com/mstgnz/gomqtt/v2/topic"
)

func (s *server) handlePublish(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Topic    string          `json:"topic"`
		Payload  json.RawMessage `json:"payload"`
		QoS      int             `json:"qos"`
		Retained bool            `json:"retained"`
	}
	if !decode(w, r, &input) {
		return
	}
	if topic.ValidateName(input.Topic) != nil {
		fail(w, r, http.StatusBadRequest, "topic must be a topic name without wildcards")
		return
	}
	if input.QoS < 0 || input.QoS > 2 {
		fail(w, r, http.StatusBadRequest, "qos must be 0, 1 or 2")
		return
	}
	user := caller(r)
	if err := s.Auth.AuthorizePublish(user.Username, "", input.Topic); err != nil {
		failWith(w, r, err)
		return
	}
	// A JSON string is sent as its text. Every other value is sent as JSON.
	payload := []byte(input.Payload)
	var text string
	if json.Unmarshal(input.Payload, &text) == nil {
		payload = []byte(text)
	}
	if err := s.Broker.PublishMessage(user.Username, input.Topic, payload, byte(input.QoS), input.Retained); err != nil {
		slog.Warn("api publish refused by a plugin", "user", user.Username, "topic", input.Topic, "error", err)
		fail(w, r, http.StatusForbidden, "a plugin refused the message")
		return
	}
	s.audit(r, "publish", "message", input.Topic, map[string]any{"qos": input.QoS, "retained": input.Retained, "size": len(payload)})
	reply(w, http.StatusOK, map[string]string{"message": "message published"})
}

func (s *server) handleListClients(w http.ResponseWriter, _ *http.Request) {
	reply(w, http.StatusOK, s.Broker.ListClients())
}

func (s *server) handleGetClient(w http.ResponseWriter, r *http.Request) {
	if !s.storeAvailable(w, r) {
		return
	}
	client, err := s.Store.GetClientInfo(r.Context(), param(r, "clientID"))
	if err != nil {
		failWith(w, r, err)
		return
	}
	reply(w, http.StatusOK, client)
}

func (s *server) handleDisconnectClient(w http.ResponseWriter, r *http.Request) {
	clientID := param(r, "clientID")
	if !s.Broker.DisconnectClient(clientID) {
		fail(w, r, http.StatusNotFound, "the client is not connected")
		return
	}
	s.audit(r, "disconnect_client", "client", clientID, nil)
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) storeAvailable(w http.ResponseWriter, r *http.Request) bool {
	if s.Store == nil || s.Audit == nil {
		fail(w, r, http.StatusServiceUnavailable, "storage is switched off")
		return false
	}
	return true
}

// queryReader reads typed query parameters and keeps the first error.
type queryReader struct {
	values url.Values
	err    error
}

func (q *queryReader) number(name string) int {
	text := q.values.Get(name)
	if text == "" {
		return 0
	}
	n, err := strconv.Atoi(text)
	if (err != nil || n < 0) && q.err == nil {
		q.err = fmt.Errorf("%s must be a number from 0", name)
	}
	return n
}

func (q *queryReader) time(name string) time.Time {
	text := q.values.Get(name)
	if text == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, text)
	if err != nil && q.err == nil {
		q.err = fmt.Errorf("%s must be a time such as 2006-01-02T15:04:05Z", name)
	}
	return t
}

// or returns the path parameter, or the query parameter when the route has none.
func or(path, query string) string {
	if path != "" {
		return path
	}
	return query
}

func (s *server) handleMessages(w http.ResponseWriter, r *http.Request) {
	if !s.storeAvailable(w, r) {
		return
	}
	q := queryReader{values: r.URL.Query()}
	query := storage.MessageQuery{
		Topic:         or(param(r, "*"), q.values.Get("topic")),
		ClientID:      or(param(r, "clientID"), q.values.Get("client_id")),
		FromTimestamp: q.time("from"),
		ToTimestamp:   q.time("to"),
		Limit:         q.number("limit"),
		Offset:        q.number("offset"),
	}
	if q.err != nil {
		fail(w, r, http.StatusBadRequest, q.err.Error())
		return
	}
	if query.Topic != "" && topic.ValidateFilter(query.Topic) != nil {
		fail(w, r, http.StatusBadRequest, "topic must be a valid topic filter")
		return
	}
	page, err := s.Store.GetMessages(r.Context(), query)
	if err != nil {
		failWith(w, r, err)
		return
	}
	reply(w, http.StatusOK, page)
}

func (s *server) handleAudit(w http.ResponseWriter, r *http.Request) {
	if !s.storeAvailable(w, r) {
		return
	}
	q := queryReader{values: r.URL.Query()}
	query := storage.AuditLogQuery{
		ActionType:    or(param(r, "actionType"), q.values.Get("action_type")),
		Username:      or(param(r, "username"), q.values.Get("username")),
		EntityType:    or(param(r, "entityType"), q.values.Get("entity_type")),
		EntityID:      or(param(r, "entityID"), q.values.Get("entity_id")),
		FromTimestamp: q.time("from"),
		ToTimestamp:   q.time("to"),
		Limit:         q.number("limit"),
		Offset:        q.number("offset"),
	}
	if q.err != nil {
		fail(w, r, http.StatusBadRequest, q.err.Error())
		return
	}
	page, err := s.Audit.GetAuditLogs(r.Context(), query)
	if err != nil {
		failWith(w, r, err)
		return
	}
	reply(w, http.StatusOK, page)
}

func (s *server) handleListUsers(w http.ResponseWriter, _ *http.Request) {
	reply(w, http.StatusOK, s.Auth.Users())
}

func (s *server) handleGetUser(w http.ResponseWriter, r *http.Request) {
	user, err := s.Auth.User(param(r, "username"))
	if err != nil {
		failWith(w, r, err)
		return
	}
	reply(w, http.StatusOK, user)
}

func (s *server) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Username string `json:"username"`
		Password string `json:"password"`
		IsAdmin  bool   `json:"is_admin"`
	}
	if !decode(w, r, &input) {
		return
	}
	user, err := s.Auth.CreateUser(r.Context(), auth.NewUser{Username: input.Username, Password: input.Password, IsAdmin: input.IsAdmin})
	if err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "create_user", "user", user.Username, map[string]any{"is_admin": user.IsAdmin})
	reply(w, http.StatusCreated, user)
}

func (s *server) handleDeleteUser(w http.ResponseWriter, r *http.Request) {
	username := param(r, "username")
	if err := s.Auth.DeleteUser(r.Context(), username); err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "delete_user", "user", username, nil)
	w.WriteHeader(http.StatusNoContent)
}

// userPermission is a permission together with its user.
type userPermission struct {
	Username string `json:"username"`
	auth.Permission
}

func permissionsOf(users ...auth.User) []userPermission {
	list := []userPermission{}
	for _, user := range users {
		for _, p := range user.Permissions {
			list = append(list, userPermission{user.Username, p})
		}
	}
	return list
}

func (s *server) handleListPermissions(w http.ResponseWriter, _ *http.Request) {
	reply(w, http.StatusOK, permissionsOf(s.Auth.Users()...))
}

func (s *server) handleGetPermissions(w http.ResponseWriter, r *http.Request) {
	user, err := s.Auth.User(param(r, "username"))
	if err != nil {
		failWith(w, r, err)
		return
	}
	reply(w, http.StatusOK, permissionsOf(user))
}

func (s *server) handleSetPermission(w http.ResponseWriter, r *http.Request) {
	var input userPermission
	if !decode(w, r, &input) {
		return
	}
	if err := s.Auth.SetPermission(r.Context(), input.Username, input.Permission); err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "create_permission", "permission", input.Username, map[string]any{"topic_pattern": input.TopicPattern, "access_level": input.AccessLevel})
	reply(w, http.StatusCreated, input)
}

func (s *server) handleDeletePermission(w http.ResponseWriter, r *http.Request) {
	username, pattern := param(r, "username"), param(r, "*")
	if err := s.Auth.RemovePermission(r.Context(), username, pattern); err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "delete_permission", "permission", username, map[string]any{"topic_pattern": pattern})
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleListRoles(w http.ResponseWriter, _ *http.Request) {
	reply(w, http.StatusOK, s.Auth.Roles())
}

func (s *server) handleGetRole(w http.ResponseWriter, r *http.Request) {
	s.replyRole(w, r, http.StatusOK, param(r, "role"))
}

func (s *server) replyRole(w http.ResponseWriter, r *http.Request, status int, name string) {
	role, err := s.Auth.Role(name)
	if err != nil {
		failWith(w, r, err)
		return
	}
	reply(w, status, role)
}

func (s *server) handleCreateRole(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Name        string            `json:"name"`
		Description string            `json:"description"`
		Permissions []auth.Permission `json:"permissions"`
	}
	if !decode(w, r, &input) {
		return
	}
	if err := s.Auth.CreateRole(r.Context(), input.Name, input.Description, input.Permissions); err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "create_role", "role", input.Name, map[string]any{"permissions": input.Permissions})
	s.replyRole(w, r, http.StatusCreated, input.Name)
}

func (s *server) handleUpdateRole(w http.ResponseWriter, r *http.Request) {
	name := param(r, "role")
	var input struct {
		Description string            `json:"description"`
		Permissions []auth.Permission `json:"permissions"`
	}
	if !decode(w, r, &input) {
		return
	}
	if err := s.Auth.UpdateRole(r.Context(), name, input.Description, input.Permissions); err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "update_role", "role", name, map[string]any{"permissions": input.Permissions})
	s.replyRole(w, r, http.StatusOK, name)
}

func (s *server) handleDeleteRole(w http.ResponseWriter, r *http.Request) {
	name := param(r, "role")
	if err := s.Auth.DeleteRole(r.Context(), name); err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "delete_role", "role", name, nil)
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleGetUserRoles(w http.ResponseWriter, r *http.Request) {
	roles, err := s.Auth.UserRoles(param(r, "username"))
	if err != nil {
		failWith(w, r, err)
		return
	}
	reply(w, http.StatusOK, roles)
}

func (s *server) handleAssignRole(w http.ResponseWriter, r *http.Request) {
	username, role := param(r, "username"), param(r, "role")
	if err := s.Auth.AssignRole(r.Context(), username, role); err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "assign_role", "user_role", username, map[string]any{"role": role})
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleUnassignRole(w http.ResponseWriter, r *http.Request) {
	username, role := param(r, "username"), param(r, "role")
	if err := s.Auth.UnassignRole(r.Context(), username, role); err != nil {
		failWith(w, r, err)
		return
	}
	s.audit(r, "remove_role", "user_role", username, map[string]any{"role": role})
	w.WriteHeader(http.StatusNoContent)
}
