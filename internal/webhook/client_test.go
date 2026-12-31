package webhook

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
)

func TestSignVerifyAndHeaders(t *testing.T) {
	payload := []byte(`{"channel_type":"whatsapp","event_type":"message.created"}`)
	secret := "my-webhook-secret"

	sig := Sign(secret, payload)
	if !VerifySignature(secret, payload, sig) {
		t.Fatalf("expected valid signature: %q", sig)
	}
	if VerifySignature("wrong-secret", payload, sig) {
		t.Fatal("expected invalid signature for wrong secret")
	}

	var gotSig, gotAuth, gotIdemp, gotCT string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("X-Hub-Signature-256")
		gotAuth = r.Header.Get("Authorization")
		gotIdemp = r.Header.Get("Idempotency-Key")
		gotCT = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cli := NewClient("0.1.0")
	res := cli.Post(context.Background(), config.WebhookConfig{
		URL:            srv.URL,
		Secret:         secret,
		SendBearerAuth: event.BoolPtr(true),
	}, "ch_main:msg1:message.created", payload)
	if res.Err != nil || res.StatusCode != 200 {
		t.Fatalf("unexpected delivery result: %+v", res)
	}
	if gotCT != "application/json" {
		t.Errorf("unexpected Content-Type: %q", gotCT)
	}
	if gotAuth != "Bearer "+secret {
		t.Errorf("unexpected Authorization: %q", gotAuth)
	}
	if gotIdemp != "ch_main:msg1:message.created" {
		t.Errorf("unexpected Idempotency-Key: %q", gotIdemp)
	}
	if !VerifySignature(secret, gotBody, gotSig) {
		t.Errorf("invalid X-Hub-Signature-256 header: %q", gotSig)
	}

	// Verify Bearer auth can be disabled while keeping HMAC-SHA256
	gotAuth = ""
	res = cli.Post(context.Background(), config.WebhookConfig{
		URL:            srv.URL,
		Secret:         secret,
		SendBearerAuth: event.BoolPtr(false),
	}, "ch_main:msg2:message.created", payload)
	if res.Err != nil || gotAuth != "" || gotSig == "" {
		t.Fatalf("expected HMAC without Bearer, got auth=%q sig=%q err=%v", gotAuth, gotSig, res.Err)
	}
}
