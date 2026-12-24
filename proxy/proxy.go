// Package proxy finds the address of a visitor behind reverse proxies.
package proxy

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

const minPrefixBits = 8 // 10.0.0.0/8 and fd00::/8 are the largest private networks in use

// List holds the proxies whose X-Forwarded-For header is believed. The empty list believes none.
type List []netip.Prefix

// Parse reads IP addresses and networks such as "10.0.0.0/8".
func Parse(entries []string) (List, error) {
	var list List
	for _, entry := range entries {
		prefix, err := netip.ParsePrefix(entry)
		if err != nil {
			addr, addrErr := netip.ParseAddr(entry)
			if addrErr != nil || addr.Zone() != "" {
				return nil, fmt.Errorf("%q is not an IP address or a network", entry)
			}
			addr = addr.Unmap()
			prefix = netip.PrefixFrom(addr, addr.BitLen())
		}
		if prefix.Bits() < minPrefixBits {
			return nil, fmt.Errorf("%q is too large: everybody in it could choose its own address", entry)
		}
		if prefix.Addr().Is4In6() {
			return nil, fmt.Errorf("%q must be written as an IPv4 network", entry)
		}
		list = append(list, prefix.Masked())
	}
	return list, nil
}

// Trusts reports whether remoteAddr, an IP address with or without a port, is a trusted proxy.
func (l List) Trusts(remoteAddr string) bool {
	addr, ok := parseAddr(remoteAddr)
	return ok && l.contains(addr)
}

func (l List) contains(addr netip.Addr) bool {
	for _, prefix := range l {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// ClientIP returns the address of the visitor. Every proxy appends the address it saw, so the
// header is read from its end and only as far as trusted proxies wrote it.
func (l List) ClientIP(remoteAddr string, header http.Header) string {
	addr, ok := parseAddr(remoteAddr)
	if !ok || !l.contains(addr) {
		if host, _, err := net.SplitHostPort(remoteAddr); err == nil {
			return host
		}
		return remoteAddr
	}
	hops := strings.Split(strings.Join(header.Values("X-Forwarded-For"), ","), ",")
	for i := len(hops) - 1; i >= 0 && l.contains(addr); i-- {
		next, ok := parseAddr(strings.TrimSpace(hops[i]))
		if !ok {
			break
		}
		addr = next
	}
	return addr.String()
}

// Handler sets the RemoteAddr of a request to the visitor for everything behind it.
func (l List) Handler(next http.Handler) http.Handler {
	if len(l) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if l.Trusts(r.RemoteAddr) {
			r = r.WithContext(r.Context()) // a copy, the request belongs to the server
			r.RemoteAddr = net.JoinHostPort(l.ClientIP(r.RemoteAddr, r.Header), "0")
		}
		next.ServeHTTP(w, r)
	})
}

func parseAddr(s string) (netip.Addr, bool) {
	addr, err := netip.ParseAddr(strings.Trim(s, "[]"))
	if err != nil {
		withPort, err := netip.ParseAddrPort(s)
		if err != nil {
			return netip.Addr{}, false
		}
		addr = withPort.Addr()
	}
	return addr.Unmap().WithZone(""), true
}
