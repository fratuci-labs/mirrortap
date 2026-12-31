package media

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

var validMediaIDRe = regexp.MustCompile(`^med_[a-f0-9]{24}$`)

// Item describes an ephemeral audio file cached in the local relay.
type Item struct {
	ID        string
	MimeType  string
	FileName  string
	SizeBytes int64
	ExpiresAt time.Time
	filePath  string
}

// Relay manages short-lived local audio files served over authenticated HTTP GET /media/{id}.
// Files are stored in an ephemeral temp directory with 0600 permissions and automatically purged
// after TTL expiration and upon Close().
type Relay struct {
	mu       sync.RWMutex
	dir      string
	ownsDir  bool
	ttl      time.Duration
	maxBytes int64
	tokenFn  func() string
	baseURL  string
	items    map[string]Item
	nowFn    func() time.Time
	stopCh   chan struct{}
	closed   bool
}

// Options configures a new ephemeral media Relay.
type Options struct {
	TempDir  string
	TTL      time.Duration
	MaxBytes int64
	BaseURL  string
	Token    string
	TokenFn  func() string
}

// NewRelay initializes an ephemeral temporary directory and starts periodic TTL cleanup.
func NewRelay(opts Options) (*Relay, error) {
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 25 << 20
	}

	var dir string
	var owns bool
	if strings.TrimSpace(opts.TempDir) != "" {
		if err := os.MkdirAll(opts.TempDir, 0o700); err != nil {
			return nil, err
		}
		var err error
		dir, err = os.MkdirTemp(opts.TempDir, "mirrortap-media-*")
		if err != nil {
			return nil, err
		}
		owns = true
	} else {
		var err error
		dir, err = os.MkdirTemp("", "mirrortap-media-*")
		if err != nil {
			return nil, err
		}
		owns = true
	}
	_ = os.Chmod(dir, 0o700)

	tokFn := opts.TokenFn
	if tokFn == nil {
		staticTok := strings.TrimSpace(opts.Token)
		tokFn = func() string { return staticTok }
	}

	r := &Relay{
		dir:      dir,
		ownsDir:  owns,
		ttl:      ttl,
		maxBytes: maxBytes,
		tokenFn:  tokFn,
		baseURL:  strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/"),
		items:    make(map[string]Item),
		nowFn:    func() time.Time { return time.Now().UTC() },
		stopCh:   make(chan struct{}),
	}
	go r.sweepLoop()
	return r, nil
}

func (r *Relay) sweepLoop() {
	interval := r.ttl / 4
	if interval < 5*time.Second {
		interval = 5 * time.Second
	}
	if interval > 30*time.Second {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.PurgeExpired()
		}
	}
}

// Store saves transient audio bytes under an opaque ID and returns its item metadata and relay URL.
func (r *Relay) Store(data []byte, mimeType, fileName string) (Item, string, error) {
	if r == nil {
		return Item{}, "", errors.New("media: relay is nil")
	}
	if len(data) == 0 {
		return Item{}, "", errors.New("media: empty audio data")
	}
	if int64(len(data)) > r.maxBytes {
		return Item{}, "", fmt.Errorf("media: payload size %d exceeds max_bytes %d", len(data), r.maxBytes)
	}

	var rnd [12]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return Item{}, "", err
	}
	id := "med_" + hex.EncodeToString(rnd[:])
	mt := strings.TrimSpace(mimeType)
	if mt == "" {
		mt = "application/octet-stream"
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return Item{}, "", errors.New("media: relay is closed")
	}
	target := filepath.Join(r.dir, id)
	if err := os.WriteFile(target, data, 0o600); err != nil {
		r.mu.Unlock()
		return Item{}, "", err
	}
	item := Item{
		ID:        id,
		MimeType:  mt,
		FileName:  strings.TrimSpace(fileName),
		SizeBytes: int64(len(data)),
		ExpiresAt: r.nowFn().Add(r.ttl),
		filePath:  target,
	}
	r.items[id] = item
	base := r.baseURL
	r.mu.Unlock()

	urlStr := "/media/" + id
	if base != "" {
		urlStr = base + urlStr
	}
	return item, urlStr, nil
}

// PurgeExpired deletes expired temporary files from disk and memory.
func (r *Relay) PurgeExpired() int {
	if r == nil {
		return 0
	}
	now := r.nowFn()
	r.mu.Lock()
	defer r.mu.Unlock()
	removed := 0
	for id, it := range r.items {
		if !now.Before(it.ExpiresAt) {
			_ = os.Remove(it.filePath)
			delete(r.items, id)
			removed++
		}
	}
	return removed
}

// Count returns the number of active non-expired items in the relay.
func (r *Relay) Count() int {
	if r == nil {
		return 0
	}
	r.PurgeExpired()
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.items)
}

// Close stops background sweeping and deletes all ephemeral files and the temp directory.
func (r *Relay) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	close(r.stopCh)
	for id, it := range r.items {
		_ = os.Remove(it.filePath)
		delete(r.items, id)
	}
	dir := r.dir
	owns := r.ownsDir
	r.mu.Unlock()

	if owns && dir != "" {
		return os.RemoveAll(dir)
	}
	return nil
}

// ServeHTTP serves GET /media/<id> protected by Authorization: Bearer <token>.
func (r *Relay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	expectedTok := ""
	if r != nil && r.tokenFn != nil {
		expectedTok = strings.TrimSpace(r.tokenFn())
	}
	if expectedTok != "" {
		authHdr := strings.TrimSpace(req.Header.Get("Authorization"))
		const prefix = "Bearer "
		if !strings.HasPrefix(authHdr, prefix) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="mirrortap-media"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		gotTok := strings.TrimSpace(strings.TrimPrefix(authHdr, prefix))
		if len(gotTok) != len(expectedTok) || subtle.ConstantTimeCompare([]byte(gotTok), []byte(expectedTok)) != 1 {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
	}

	id := strings.TrimPrefix(req.URL.Path, "/media/")
	if !validMediaIDRe.MatchString(id) {
		http.NotFound(w, req)
		return
	}

	r.mu.RLock()
	item, ok := r.items[id]
	now := r.nowFn()
	r.mu.RUnlock()

	if !ok || !now.Before(item.ExpiresAt) {
		if ok {
			r.PurgeExpired()
		}
		http.NotFound(w, req)
		return
	}

	f, err := os.Open(item.filePath)
	if err != nil {
		http.NotFound(w, req)
		return
	}
	defer f.Close()

	w.Header().Set("Content-Type", item.MimeType)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", item.SizeBytes))
	if req.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	_, _ = io.Copy(w, f)
}
