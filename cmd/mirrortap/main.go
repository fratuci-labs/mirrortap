package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	// Embed fallback root CA certificates in pure Go for Android and minimal containers.
	_ "golang.org/x/crypto/x509roots/fallback"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/media"
	"github.com/fratuci-labs/mirrortap/internal/netdns"
	"github.com/fratuci-labs/mirrortap/internal/outbox"
	"github.com/fratuci-labs/mirrortap/internal/sources"
	"github.com/fratuci-labs/mirrortap/internal/storage"
	"github.com/fratuci-labs/mirrortap/internal/web"
	"github.com/fratuci-labs/mirrortap/internal/webhook"
)

var version = "0.2.0"

func main() {
	var (
		cfgPath              = flag.String("config", "", "Path to YAML or JSON config file")
		listen               = flag.String("listen", "", "Local HTTP listen address (default 127.0.0.1:8787)")
		allowRemote          = flag.Bool("allow-remote", false, "Allow binding HTTP server to non-loopback addresses (use with caution)")
		noUI                 = flag.Bool("no-ui", false, "Disable local web UI (keeps /media relay if enabled)")
		dataDir              = flag.String("data-dir", "", "Directory for SQLite session/cursor/outbox state")
		webhookURL           = flag.String("webhook-url", "", "Global destination webhook URL")
		webhookSecret        = flag.String("webhook-secret", "", "Global webhook secret (HMAC-SHA256 + Bearer)")
		deliveryMode         = flag.String("delivery-mode", "", "Delivery mode: passthrough (RAM only, default) or outbox (ephemeral SQLite)")
		enableAudioRelay     = flag.Bool("enable-audio-relay", false, "Enable temporary local HTTP audio relay (/media/<id>)")
		mediaTTLSec          = flag.Int("media-ttl-sec", 0, "Ephemeral audio relay TTL in seconds (default 600)")
		mediaMaxMB           = flag.Int("media-max-mb", 0, "Maximum audio file size in MiB (default 5)")
		mediaTempDir         = flag.String("media-temp-dir", "", "Parent temp directory for ephemeral audio relay")
		mediaBaseURL         = flag.String("media-base-url", "", "External/local base URL used in audio_url")
		mediaToken           = flag.String("media-token", "", "Bearer token for /media/<id> (defaults to webhook secret)")
		zeroMediaFlag        = flag.String("zero-media-output", "", "Force zero-media webhook output (true|false)")
		redactSecretsFlag    = flag.String("redact-secrets", "", "Enable pure-regex password/credential redaction (true|false)")
		redactOTP            = flag.Bool("redact-otp", false, "Also redact contextual 2FA/OTP codes")
		transcriptionEnabled  = flag.Bool("transcription-enabled", false, "Enable optional speech-to-text audio transcription")
		transcriptionProvider = flag.String("transcription-provider", "", "Transcription provider: whisper_local, openai_compatible, or command")
		transcriptionURL      = flag.String("transcription-endpoint", "", "OpenAI-compatible transcription endpoint URL")
		transcriptionKey     = flag.String("transcription-api-key", "", "API key for transcription endpoint")
		transcriptionModel   = flag.String("transcription-model", "", "Speech-to-text model name (default whisper-1)")
		transcriptionMode    = flag.String("transcription-dispatch-mode", "", "Transcription dispatch mode: async (2-phase) or sync")
		dnsServers           = flag.String("dns-servers", "", "Comma-separated custom DNS servers (useful on Android/containers)")
		dnsFile              = flag.String("dns-file", "", "Path to dynamically updated DNS server list file")
		showVersion          = flag.Bool("version", false, "Print version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Printf("mirrortap %s (read-only multichannel webhook gateway)\n", version)
		fmt.Printf("drivers: %s\n", strings.Join(sources.RegisteredDrivers(), ", "))
		return
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		logger.Error("failed to load configuration", "err", err)
		os.Exit(1)
	}

	// Apply explicit CLI flag overrides on top of file + MIRRORTAP_* env vars.
	visited := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { visited[f.Name] = true })

	if visited["listen"] {
		cfg.Listen = *listen
	}
	if visited["allow-remote"] {
		cfg.AllowRemote = *allowRemote
	}
	if visited["no-ui"] {
		cfg.NoUI = *noUI
	}
	if visited["data-dir"] {
		cfg.DataDir = *dataDir
	}
	if visited["webhook-url"] {
		cfg.Webhook.URL = *webhookURL
	}
	if visited["webhook-secret"] {
		cfg.Webhook.Secret = *webhookSecret
	}
	if visited["delivery-mode"] {
		cfg.Delivery.Mode = *deliveryMode
	}
	if visited["enable-audio-relay"] {
		cfg.Media.EnableAudioRelay = *enableAudioRelay
	}
	if visited["media-ttl-sec"] && *mediaTTLSec > 0 {
		cfg.Media.TTLSec = *mediaTTLSec
	}
	if visited["media-max-mb"] && *mediaMaxMB > 0 {
		cfg.Media.MaxBytes = int64(*mediaMaxMB) << 20
	}
	if visited["media-temp-dir"] {
		cfg.Media.TempDir = *mediaTempDir
	}
	if visited["media-base-url"] {
		cfg.Media.BaseURL = *mediaBaseURL
	}
	if visited["media-token"] {
		cfg.Media.Token = *mediaToken
	}
	if visited["zero-media-output"] {
		v := strings.EqualFold(strings.TrimSpace(*zeroMediaFlag), "true") || strings.TrimSpace(*zeroMediaFlag) == "1"
		cfg.ZeroMedia.Enabled = event.BoolPtr(v)
	}
	if visited["redact-secrets"] {
		v := strings.EqualFold(strings.TrimSpace(*redactSecretsFlag), "true") || strings.TrimSpace(*redactSecretsFlag) == "1"
		cfg.Redaction.Enabled = event.BoolPtr(v)
	}
	if visited["redact-otp"] {
		cfg.Redaction.EnableOTPRule = *redactOTP
	}
	if visited["transcription-enabled"] {
		cfg.Transcription.Enabled = *transcriptionEnabled
	}
	if visited["transcription-provider"] {
		cfg.Transcription.Provider = *transcriptionProvider
	}
	if visited["transcription-endpoint"] {
		cfg.Transcription.EndpointURL = *transcriptionURL
	}
	if visited["transcription-api-key"] {
		cfg.Transcription.APIKey = *transcriptionKey
	}
	if visited["transcription-model"] {
		cfg.Transcription.Model = *transcriptionModel
	}
	if visited["transcription-dispatch-mode"] {
		cfg.Transcription.DispatchMode = *transcriptionMode
	}
	if visited["dns-servers"] {
		cfg.DNSServers = strings.Split(*dnsServers, ",")
	}
	if visited["dns-file"] {
		cfg.DNSFile = *dnsFile
	}

	if err := cfg.NormalizeAndValidate(); err != nil {
		logger.Error("invalid configuration", "err", err)
		os.Exit(1)
	}

	// Print mandatory transparency disclaimer banner.
	fmt.Println("================================================================================")
	fmt.Printf(" mirrortap %s — Read-Only Multichannel Webhook Gateway (CGO_ENABLED=0)\n", version)
	fmt.Println("--------------------------------------------------------------------------------")
	fmt.Println(" " + config.DisclaimerText)
	fmt.Println("================================================================================")

	if cfg.AllowRemote && !config.IsLoopbackListen(cfg.Listen) {
		logger.Warn("SECURITY WARNING: HTTP server bound to non-loopback address via --allow-remote", "listen", cfg.Listen)
	}

	if dr := netdns.Configure(cfg.DNSServers, cfg.DNSFile); dr != nil {
		logger.Info("custom pure-Go DNS resolver enabled", "servers", dr.Servers(), "dns_file", cfg.DNSFile)
	}

	dbPath := filepath.Join(cfg.DataDir, "mirrortap.sqlite")
	store, err := storage.Open(dbPath)
	if err != nil {
		logger.Error("failed to open sqlite store", "path", dbPath, "err", err)
		os.Exit(1)
	}
	defer store.Close()

	var mgr *sources.Manager

	var relay *media.Relay
	if cfg.Media.EnableAudioRelay {
		relay, err = media.NewRelay(media.Options{
			TempDir:  cfg.Media.TempDir,
			TTL:      cfg.Media.EffectiveTTL(),
			MaxBytes: cfg.Media.EffectiveMaxBytes(),
			BaseURL:  cfg.EffectiveMediaBaseURL(),
			TokenFn: func() string {
				if mgr != nil {
					return mgr.ConfigSnapshot().EffectiveMediaToken()
				}
				return cfg.EffectiveMediaToken()
			},
		})
		if err != nil {
			logger.Error("failed to initialize ephemeral audio relay", "err", err)
			os.Exit(1)
		}
		defer relay.Close()
		logger.Info("ephemeral audio relay enabled", "ttl", cfg.Media.EffectiveTTL(), "max_bytes", cfg.Media.EffectiveMaxBytes())
	}

	whClient := webhook.NewClient(version)
	disp := outbox.NewDispatcher(store.DB(), whClient, cfg.Delivery, func(channelID string) config.WebhookConfig {
		if mgr != nil {
			return mgr.ResolveWebhook(channelID)
		}
		return cfg.Webhook
	})

	mgr, err = sources.NewManager(cfg, store, relay, disp, logger)
	if err != nil {
		logger.Error("failed to initialize source manager", "err", err)
		os.Exit(1)
	}

	srv, err := web.NewServer(web.Options{
		Version:     version,
		ListenAddr:  cfg.Listen,
		AllowRemote: cfg.AllowRemote,
		NoUI:        cfg.NoUI,
		Manager:     mgr,
		Dispatcher:  disp,
		Relay:       relay,
		WHClient:    whClient,
	})
	if err != nil {
		logger.Error("failed to initialize local HTTP server", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	disp.Start(ctx)
	if err := mgr.Start(ctx); err != nil {
		logger.Error("failed to start sources", "err", err)
		os.Exit(1)
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("local HTTP server listening",
			"addr", cfg.Listen,
			"ui_enabled", !cfg.NoUI,
			"delivery_mode", cfg.Delivery.Mode,
			"drivers", strings.Join(sources.RegisteredDrivers(), ","),
		)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down gracefully...")
	case sErr := <-errCh:
		if sErr != nil {
			logger.Error("http server error", "err", sErr)
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	_ = mgr.Stop(shutCtx)
	disp.Stop()
	logger.Info("mirrortap stopped cleanly")
}
