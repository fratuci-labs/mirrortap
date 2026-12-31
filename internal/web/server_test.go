package web

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/media"
	"github.com/fratuci-labs/mirrortap/internal/outbox"
	"github.com/fratuci-labs/mirrortap/internal/sources"
	"github.com/fratuci-labs/mirrortap/internal/storage"
	"github.com/fratuci-labs/mirrortap/internal/webhook"
)

func TestServerLoopbackGuardAndEndpoints(t *testing.T) {
	// Non-loopback bind must be rejected unless AllowRemote=true
	if _, err := NewServer(Options{ListenAddr: "0.0.0.0:8787", AllowRemote: false}); err == nil {
		t.Fatal("expected loopback guard error for 0.0.0.0 without AllowRemote")
	}

	// Set up mock webhook target to verify /api/webhook/test HMAC signing
	var gotSig, gotAuth string
	var gotBody []byte
	whTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("X-Hub-Signature-256")
		gotAuth = r.Header.Get("Authorization")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"received":true}`))
	}))
	defer whTarget.Close()

	st, err := storage.Open(filepath.Join(t.TempDir(), "web.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	relay, err := media.NewRelay(media.Options{
		TTL:   5 * time.Minute,
		Token: "media-secret",
	})
	if err != nil {
		t.Fatalf("media.NewRelay: %v", err)
	}
	defer relay.Close()

	cfg := config.DefaultConfig()
	cfg.DataDir = t.TempDir()
	cfg.Webhook.URL = whTarget.URL
	cfg.Webhook.Secret = "wh-secret-xyz"

	var mgr *sources.Manager
	disp := outbox.NewDispatcher(st.DB(), webhook.NewClient("test"), cfg.Delivery, func(id string) config.WebhookConfig {
		return mgr.ResolveWebhook(id)
	})
	mgr, err = sources.NewManager(cfg, st, relay, disp, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	srv, err := NewServer(Options{
		Version:    "0.1.0",
		ListenAddr: "127.0.0.1:8787",
		Manager:    mgr,
		Dispatcher: disp,
		Relay:      relay,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// 1. Index HTML includes disclaimer
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "READ-ONLY BY DESIGN") {
		t.Fatalf("unexpected index response: %d", rec.Code)
	}

	// 2. Status endpoint returns read_only=true and disclaimer
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/status", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"read_only":true`) {
		t.Fatalf("unexpected /api/status: %d %s", rec.Code, rec.Body.String())
	}

	// 3. Create channel and verify secret masking on GET /api/channels
	chBody := `{"id":"ch_tg","driver":"telegram","enabled":true,"credentials":{"telegram_app_id":12345,"telegram_app_hash":"SUPERSECRETHASH999"}}`
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/channels", strings.NewReader(chBody)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("create channel failed: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "SUPERSECRETHASH999") {
		t.Fatalf("telegram app hash leaked unmasked in response: %s", rec.Body.String())
	}

	// 3b. Update direct vs. selected-groups filters via /api/channels/{id}/filters and query /groups
	fltBody := `{"capture_direct":true,"capture_groups":true,"allowed_groups":["Suporte","tg:-100999"]}`
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/api/channels/ch_tg/filters", strings.NewReader(fltBody)))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"Suporte"`) {
		t.Fatalf("update filters failed: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/channels/ch_tg/groups", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"groups"`) {
		t.Fatalf("discover groups endpoint failed: %d %s", rec.Code, rec.Body.String())
	}

	// 4. Test webhook endpoint sends valid HMAC-SHA256 & Bearer
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/webhook/test", strings.NewReader(`{}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("webhook test failed: %d %s", rec.Code, rec.Body.String())
	}
	if gotAuth != "Bearer wh-secret-xyz" || !webhook.VerifySignature("wh-secret-xyz", gotBody, gotSig) {
		t.Fatalf("invalid webhook auth/sig: auth=%q sig=%q", gotAuth, gotSig)
	}

	// 5. Interactive regex redactor test endpoint
	rec = httptest.NewRecorder()
	reqRed := bytes.NewBufferString(`{"text":"senha: MinhaSenha123"}`)
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/redact/test", reqRed))
	if rec.Code != http.StatusOK {
		t.Fatalf("redact test failed: %d %s", rec.Code, rec.Body.String())
	}
	var redResp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &redResp)
	if strings.Contains(redResp["output"].(string), "MinhaSenha123") {
		t.Fatalf("expected password masked, got %+v", redResp)
	}

	// 6. Media relay route enforces Bearer token
	item, _, err := relay.Store([]byte("AUDIO"), "audio/ogg", "a.ogg")
	if err != nil {
		t.Fatalf("relay.Store: %v", err)
	}
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/media/"+item.ID, nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token on /media, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	reqMed := httptest.NewRequest(http.MethodGet, "/media/"+item.ID, nil)
	reqMed.Header.Set("Authorization", "Bearer media-secret")
	srv.Handler().ServeHTTP(rec, reqMed)
	if rec.Code != http.StatusOK || rec.Body.String() != "AUDIO" {
		t.Fatalf("expected 200 AUDIO, got %d %q", rec.Code, rec.Body.String())
	}

	// 7. QR SVG generator works cleanly
	svg, err := RenderQRSVG("tg://login?token=abc123")
	if err != nil || !strings.Contains(svg, "<svg") {
		t.Fatalf("RenderQRSVG failed: err=%v svg=%q", err, svg)
	}

	// 8. Whisper on-demand model catalog API returns exclusively small-q5_1
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/transcription/models", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"small-q5_1"`) || strings.Contains(rec.Body.String(), `"base-q5_1"`) {
		t.Fatalf("unexpected /api/transcription/models response: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/transcription/models/select", strings.NewReader(`{"model_id":"small-q5_1"}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 selecting non-downloaded model, got %d %s", rec.Code, rec.Body.String())
	}

	// 9. PUT /api/settings updates media.send_voice_base64 in real time and persists to SQLite
	if !mgr.ConfigSnapshot().Media.ShouldSendVoiceBase64() {
		t.Fatal("expected send_voice_base64=true initially")
	}
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/api/settings", strings.NewReader(`{"media":{"send_voice_base64":false,"voice_only":true}}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /api/settings media failed: %d %s", rec.Code, rec.Body.String())
	}
	if mgr.ConfigSnapshot().Media.ShouldSendVoiceBase64() {
		t.Fatal("expected send_voice_base64=false applied immediately in manager")
	}
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/settings", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"send_voice_base64":false`) {
		t.Fatalf("expected GET /api/settings to report send_voice_base64:false, got %d %s", rec.Code, rec.Body.String())
	}
}
