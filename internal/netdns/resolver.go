package netdns

import (
	"context"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// DynamicResolver routes Go's pure-Go DNS lookups through explicit nameservers
// (and/or a dynamically updated file, e.g., populated by Android ConnectivityManager).
type DynamicResolver struct {
	mu           sync.RWMutex
	staticList   []string
	filePath     string
	fileModTime  time.Time
	fileServers  []string
	roundRobin   uint64
	dialTimeout  time.Duration
}

// Configure installs a custom net.DefaultResolver when servers or filePath are provided.
// Returns the installed DynamicResolver (or nil when neither is set).
func Configure(servers []string, filePath string) *DynamicResolver {
	cleanStatic := NormalizeServers(servers)
	fp := strings.TrimSpace(filePath)
	if len(cleanStatic) == 0 && fp == "" {
		return nil
	}
	dr := &DynamicResolver{
		staticList:  cleanStatic,
		filePath:    fp,
		dialTimeout: 4 * time.Second,
	}
	dr.refreshFromFile()
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial:     dr.Dial,
	}
	return dr
}

// NormalizeServers cleans a list of IP or host:port DNS entries, adding :53 when omitted.
func NormalizeServers(raw []string) []string {
	seen := make(map[string]bool, len(raw))
	out := make([]string, 0, len(raw))
	for _, entry := range raw {
		for _, tok := range strings.FieldsFunc(entry, func(r rune) bool {
			return r == ',' || r == ';' || r == '\n' || r == '\r' || r == ' ' || r == '\t'
		}) {
			s := strings.TrimSpace(tok)
			if s == "" || strings.HasPrefix(s, "#") {
				continue
			}
			addr := formatDNSAddr(s)
			if addr != "" && !seen[addr] {
				seen[addr] = true
				out = append(out, addr)
			}
		}
	}
	return out
}

func formatDNSAddr(raw string) string {
	if _, _, err := net.SplitHostPort(raw); err == nil {
		return raw
	}
	if ip := net.ParseIP(strings.Trim(raw, "[]")); ip != nil {
		return net.JoinHostPort(ip.String(), "53")
	}
	return net.JoinHostPort(raw, "53")
}

// Servers returns the active ordered DNS server list (file entries take priority over static fallbacks).
func (d *DynamicResolver) Servers() []string {
	d.refreshFromFile()
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]string, 0, len(d.fileServers)+len(d.staticList))
	seen := make(map[string]bool)
	for _, s := range d.fileServers {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, s := range d.staticList {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func (d *DynamicResolver) refreshFromFile() {
	if d == nil || d.filePath == "" {
		return
	}
	fi, err := os.Stat(d.filePath)
	if err != nil {
		return
	}
	d.mu.RLock()
	same := !fi.ModTime().After(d.fileModTime) && !d.fileModTime.IsZero()
	d.mu.RUnlock()
	if same {
		return
	}
	raw, err := os.ReadFile(d.filePath)
	if err != nil {
		return
	}
	parsed := NormalizeServers([]string{string(raw)})
	d.mu.Lock()
	d.fileServers = parsed
	d.fileModTime = fi.ModTime()
	d.mu.Unlock()
}

// Dial connects to one of the configured DNS servers with fallback across the list.
func (d *DynamicResolver) Dial(ctx context.Context, network, _ string) (net.Conn, error) {
	servers := d.Servers()
	if len(servers) == 0 {
		servers = []string{"1.1.1.1:53", "8.8.8.8:53"}
	}
	d.mu.Lock()
	start := int(d.roundRobin % uint64(len(servers)))
	d.roundRobin++
	timeout := d.dialTimeout
	d.mu.Unlock()

	if timeout <= 0 {
		timeout = 4 * time.Second
	}
	dialer := &net.Dialer{Timeout: timeout}
	var lastErr error
	for i := 0; i < len(servers); i++ {
		target := servers[(start+i)%len(servers)]
		conn, err := dialer.DialContext(ctx, network, target)
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}
