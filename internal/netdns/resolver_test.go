package netdns

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNormalizeServers(t *testing.T) {
	got := NormalizeServers([]string{"1.1.1.1, 8.8.8.8:5353", "2606:4700:4700::1111", "[2001:4860:4860::8888]:53", "1.1.1.1"})
	want := []string{"1.1.1.1:53", "8.8.8.8:5353", "[2606:4700:4700::1111]:53", "[2001:4860:4860::8888]:53"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("index %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

func TestDynamicResolverReloadsOnFileUpdate(t *testing.T) {
	dir := t.TempDir()
	dnsFile := filepath.Join(dir, "dns_servers.txt")
	if err := os.WriteFile(dnsFile, []byte("192.168.1.1\n"), 0o600); err != nil {
		t.Fatalf("write initial dns file: %v", err)
	}

	dr := &DynamicResolver{
		staticList: NormalizeServers([]string{"1.1.1.1"}),
		filePath:   dnsFile,
	}
	got := dr.Servers()
	if len(got) != 2 || got[0] != "192.168.1.1:53" || got[1] != "1.1.1.1:53" {
		t.Fatalf("unexpected initial servers: %v", got)
	}

	// Update file with future mtime to ensure reload detection
	future := time.Now().Add(2 * time.Second)
	if err := os.WriteFile(dnsFile, []byte("10.0.0.1\n9.9.9.9\n"), 0o600); err != nil {
		t.Fatalf("update dns file: %v", err)
	}
	_ = os.Chtimes(dnsFile, future, future)

	got2 := dr.Servers()
	if len(got2) != 3 || got2[0] != "10.0.0.1:53" || got2[1] != "9.9.9.9:53" || got2[2] != "1.1.1.1:53" {
		t.Fatalf("expected updated servers, got: %v", got2)
	}
}
