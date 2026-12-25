package admin

import (
	"cmp"
	"errors"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mstgnz/gomqtt/v2/mqtt"
	"github.com/mstgnz/gomqtt/v2/storage"
	"github.com/mstgnz/gomqtt/v2/topic"
)

const (
	recentMessages = 100 // the topic and QoS tables count these
	shownMessages  = 10
	shownTopics    = 10
	shownClients   = 100
	dateFormat     = "2006-01-02" // what a date input sends
)

type topicCount struct {
	Topic string
	Count int
}

type dashboard struct {
	Clients       int
	Subscriptions int
	Retained      int
	Messages      int
	MemoryMB      uint64
	Started       time.Time
	Uptime        time.Duration
	Counted       int
	QoS           [3]int
	Topics        []topicCount
	Recent        []storage.Message
}

func (s *server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	history, err := s.Store.GetMessages(r.Context(), storage.MessageQuery{Limit: recentMessages})
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	data := dashboard{
		Clients:       len(s.Broker.ListClients()),
		Subscriptions: s.Broker.SubscriptionCount(),
		Retained:      s.Broker.RetainedMessageCount(),
		Messages:      history.TotalCount,
		MemoryMB:      memory.Alloc >> 20,
		Started:       s.started,
		Uptime:        time.Since(s.started).Round(time.Second),
		Counted:       len(history.Messages),
		Recent:        history.Messages[:min(shownMessages, len(history.Messages))],
	}
	counts := make(map[string]int)
	for _, m := range history.Messages {
		counts[m.Topic]++
		if int(m.QoS) < len(data.QoS) {
			data.QoS[m.QoS]++
		}
	}
	data.Topics = topTopics(counts)
	s.render(w, r, http.StatusOK, "dashboard", data)
}

func topTopics(counts map[string]int) []topicCount {
	topics := make([]topicCount, 0, len(counts))
	for name, count := range counts {
		topics = append(topics, topicCount{name, count})
	}
	slices.SortFunc(topics, func(a, b topicCount) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.Topic, b.Topic))
	})
	return topics[:min(shownTopics, len(topics))]
}

func (s *server) handleClients(w http.ResponseWriter, r *http.Request) {
	search := r.URL.Query().Get("q")
	clients := slices.DeleteFunc(s.Broker.ListClients(), func(c mqtt.ConnectedClient) bool {
		return !strings.Contains(c.ID, search) && !strings.Contains(c.Username, search)
	})
	slices.SortFunc(clients, func(a, b mqtt.ConnectedClient) int { return cmp.Compare(a.ID, b.ID) })
	s.render(w, r, http.StatusOK, "clients", struct {
		Search  string
		Total   int
		Clients []mqtt.ConnectedClient
	}{search, len(clients), clients[:min(shownClients, len(clients))]})
}

// list is the data of a page with a filter form and page links.
type list struct {
	Filter   url.Values
	Error    string
	Rows     any
	Total    int
	Previous string
	Next     string
}

// link returns the address of another page with the same filter.
func link(r *http.Request, offset int) string {
	query := r.URL.Query()
	query.Set("offset", strconv.Itoa(offset))
	return r.URL.Path + "?" + query.Encode()
}

func (l *list) addLinks(r *http.Request, offset int, more bool) {
	if offset > 0 {
		l.Previous = link(r, max(0, offset-storage.DefaultPageSize))
	}
	if more {
		l.Next = link(r, offset+storage.DefaultPageSize)
	}
}

func readOffset(query url.Values) (int, error) {
	text := query.Get("offset")
	if text == "" {
		return 0, nil
	}
	offset, err := strconv.Atoi(text)
	if err != nil || offset < 0 {
		return 0, errors.New("the page number is not valid")
	}
	return offset, nil
}

// readDates returns the start of the first day and the end of the last day, in UTC.
func readDates(query url.Values) (from, to time.Time, err error) {
	if text := query.Get("from"); text != "" {
		if from, err = time.Parse(dateFormat, text); err != nil {
			return from, to, errors.New("the first day is not a date")
		}
	}
	if text := query.Get("to"); text != "" {
		if to, err = time.Parse(dateFormat, text); err != nil {
			return from, to, errors.New("the last day is not a date")
		}
		to = to.AddDate(0, 0, 1).Add(-time.Microsecond)
	}
	return from, to, nil
}

func (s *server) handleMessages(w http.ResponseWriter, r *http.Request) {
	filter := r.URL.Query()
	data := list{Filter: filter}
	offset, err := readOffset(filter)
	if name := filter.Get("topic"); err == nil && name != "" && topic.ValidateFilter(name) != nil {
		err = errors.New("the topic filter is not valid")
	}
	if err != nil {
		data.Error = err.Error()
		s.render(w, r, http.StatusBadRequest, "messages", data)
		return
	}
	result, err := s.Store.GetMessages(r.Context(), storage.MessageQuery{
		Topic: filter.Get("topic"), ClientID: filter.Get("client"), Limit: storage.DefaultPageSize, Offset: offset,
	})
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	data.Rows, data.Total = result.Messages, result.TotalCount
	data.addLinks(r, offset, result.HasMore)
	s.render(w, r, http.StatusOK, "messages", data)
}

func (s *server) handleAudit(w http.ResponseWriter, r *http.Request) {
	filter := r.URL.Query()
	data := list{Filter: filter}
	offset, err := readOffset(filter)
	from, to, dateErr := readDates(filter)
	if err = cmp.Or(err, dateErr); err != nil {
		data.Error = err.Error()
		s.render(w, r, http.StatusBadRequest, "audit", data)
		return
	}
	result, err := s.Store.GetAuditLogs(r.Context(), storage.AuditLogQuery{
		ActionType: filter.Get("action"), Username: filter.Get("user"), FromTimestamp: from, ToTimestamp: to,
		Limit: storage.DefaultPageSize, Offset: offset,
	})
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	data.Rows, data.Total = result.Logs, result.TotalCount
	data.addLinks(r, offset, result.HasMore)
	s.render(w, r, http.StatusOK, "audit", data)
}
