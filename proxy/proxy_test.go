package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientIP(t *testing.T) {
	list, err := Parse([]string{"127.0.0.1", "10.0.0.0/8", "2001:db8:1::/48"})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		peer      string
		forwarded []string
		want      string
	}{
		"direct visitor cannot choose":   {"192.0.2.1:99", []string{"10.0.0.1"}, "192.0.2.1"},
		"one proxy":                      {"127.0.0.1:99", []string{"192.0.2.1"}, "192.0.2.1"},
		"visitor sent a header itself":   {"127.0.0.1:99", []string{"1.1.1.1, 192.0.2.1"}, "192.0.2.1"},
		"visitor names a trusted proxy":  {"127.0.0.1:99", []string{"1.1.1.1, 10.0.0.9, 192.0.2.1"}, "192.0.2.1"},
		"two proxies":                    {"127.0.0.1:99", []string{"1.1.1.1, 192.0.2.1, 10.0.0.2"}, "192.0.2.1"},
		"two header lines":               {"127.0.0.1:99", []string{"192.0.2.1", "10.0.0.2"}, "192.0.2.1"},
		"visitor inside the own network": {"127.0.0.1:99", []string{"10.0.0.7"}, "10.0.0.7"},
		"no header":                      {"127.0.0.1:99", nil, "127.0.0.1"},
		"broken header":                  {"127.0.0.1:99", []string{"1.1.1.1, unknown"}, "127.0.0.1"},
		"address with a port":            {"127.0.0.1:99", []string{"192.0.2.1:5000"}, "192.0.2.1"},
		"IPv6":                           {"[2001:db8:1::5]:99", []string{"2001:db8:2::1"}, "2001:db8:2::1"},
		"IPv6 in brackets":               {"[2001:db8:1::5]:99", []string{"[2001:db8:2::1]"}, "2001:db8:2::1"},
		"IPv6 with a port":               {"[2001:db8:1::5]:99", []string{"[2001:db8:2::1]:5000"}, "2001:db8:2::1"},
		"IPv4 in IPv6":                   {"[::ffff:127.0.0.1]:99", []string{"::ffff:192.0.2.1"}, "192.0.2.1"},
		"direct link-local visitor":      {"[fe80::1%eth0]:99", []string{"10.0.0.1"}, "fe80::1%eth0"},
		"peer without an address":        {"pipe", []string{"192.0.2.1"}, "pipe"},
	} {
		header := http.Header{"X-Forwarded-For": c.forwarded}
		if got := list.ClientIP(c.peer, header); got != c.want {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
		if got := List(nil).ClientIP("127.0.0.1:99", header); got != "127.0.0.1" {
			t.Errorf("%s: the empty list believed the header: %s", name, got)
		}
	}
}

func TestParseRefusesUnsafeEntries(t *testing.T) {
	for _, entry := range []string{"", "proxy.example.com", "0.0.0.0/0", "128.0.0.0/1", "::/0", "2000::/3", "10.0.0.0/33", "fe80::1%eth0", "::ffff:10.0.0.0/104"} {
		if list, err := Parse([]string{"127.0.0.1", entry}); err == nil {
			t.Errorf("%q was accepted: %v", entry, list)
		}
	}
	if list, err := Parse([]string{"::ffff:10.0.0.1", "10.1.2.3/8"}); err != nil || !list.Trusts("10.0.0.1:5") || !list.Trusts("10.9.9.9") {
		t.Errorf("list %v, error %v", list, err)
	}
}

func TestHandler(t *testing.T) {
	list, err := Parse([]string{"127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		list       List
		peer, want string
	}{
		{list, "127.0.0.1:99", "[2001:db8::1]:0"},
		{list, "192.0.2.9:99", "192.0.2.9:99"},
		{nil, "127.0.0.1:99", "127.0.0.1:99"},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.RemoteAddr = c.peer
		r.Header.Set("X-Forwarded-For", "2001:db8::1")
		var got string
		c.list.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r.RemoteAddr })).ServeHTTP(httptest.NewRecorder(), r)
		if got != c.want || r.RemoteAddr != c.peer {
			t.Errorf("from %s: inside %s, want %s, outside %s", c.peer, got, c.want, r.RemoteAddr)
		}
	}
}
