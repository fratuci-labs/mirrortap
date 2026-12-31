package media

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestRelayAuthTTLAndSizeCap(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	relay, err := NewRelay(Options{
		TTL:      10 * time.Minute,
		MaxBytes: 1024,
		BaseURL:  "http://127.0.0.1:8787",
		Token:    "secret-media-tok",
	})
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}
	defer relay.Close()
	relay.nowFn = func() time.Time { return now }

	// Oversized file rejected
	if _, _, err := relay.Store(make([]byte, 2048), "audio/ogg", "big.ogg"); err == nil {
		t.Fatal("expected error for oversized audio")
	}

	item, urlStr, err := relay.Store([]byte("opus-bytes"), "audio/ogg; codecs=opus", "voice.ogg")
	if err != nil {
		t.Fatalf("Store: %v", err)
	}
	if urlStr != "http://127.0.0.1:8787/media/"+item.ID {
		t.Fatalf("unexpected url: %q", urlStr)
	}

	// Missing Authorization rejected
	rec := httptest.NewRecorder()
	relay.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/media/"+item.ID, nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without bearer token, got %d", rec.Code)
	}

	// Wrong token rejected
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/media/"+item.ID, nil)
	req.Header.Set("Authorization", "Bearer wrong")
	relay.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 with wrong token, got %d", rec.Code)
	}

	// Valid token succeeds
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/media/"+item.ID, nil)
	req.Header.Set("Authorization", "Bearer secret-media-tok")
	relay.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "opus-bytes" {
		t.Fatalf("expected 200 with payload, got %d %q", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "audio/ogg; codecs=opus" {
		t.Fatalf("unexpected content-type: %q", ct)
	}

	// Path traversal blocked
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/media/../../etc/passwd", nil)
	req.Header.Set("Authorization", "Bearer secret-media-tok")
	relay.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on traversal, got %d", rec.Code)
	}

	// Expiration removes file from disk and returns 404
	now = now.Add(11 * time.Minute)
	if purged := relay.PurgeExpired(); purged != 1 {
		t.Fatalf("expected 1 purged file, got %d", purged)
	}
	if _, err := os.Stat(item.filePath); !os.IsNotExist(err) {
		t.Fatalf("expected expired file deleted from disk, stat err=%v", err)
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/media/"+item.ID, nil)
	req.Header.Set("Authorization", "Bearer secret-media-tok")
	relay.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after expiration, got %d", rec.Code)
	}
}
