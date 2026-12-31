package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/webhook"
)

// TargetResolver resolves the live WebhookConfig for a channel ID at delivery time.
type TargetResolver func(channelID string) config.WebhookConfig

// Stats summarizes delivery queue and recent runtime counters.
type Stats struct {
	Mode              string        `json:"mode"`
	DeleteOnDelivery  bool          `json:"delete_on_delivery"`
	Pending           int64         `json:"pending"`
	DeliveredTotal    int64         `json:"delivered_total"`
	DeliveredStored   int64         `json:"delivered_stored"`
	Dead              int64         `json:"dead"`
	FailedAttempts    int64         `json:"failed_attempts"`
	RecentErrors      []RecentError `json:"recent_errors,omitempty"`
}

// RecentError records a concise non-payload delivery error for UI troubleshooting.
type RecentError struct {
	IdempotencyKey string `json:"idempotency_key"`
	ChannelID      string `json:"channel_id"`
	StatusCode     int    `json:"status_code"`
	Error          string `json:"error"`
	At             string `json:"at"`
}

// Row represents a queued or dead event row inspected via the local API.
type Row struct {
	ID             int64  `json:"id"`
	IdempotencyKey string `json:"idempotency_key"`
	ChannelID      string `json:"channel_id"`
	WebhookURL     string `json:"webhook_url"`
	Status         string `json:"status"`
	Attempts       int    `json:"attempts"`
	MaxAttempts    int    `json:"max_attempts"`
	NextAttemptAt  string `json:"next_attempt_at"`
	LastStatus     int    `json:"last_status"`
	LastError      string `json:"last_error"`
	CreatedAt      string `json:"created_at"`
	DeliveredAt    string `json:"delivered_at,omitempty"`
}

// Dispatcher handles event delivery either via an ephemeral SQLite Outbox (mode="outbox")
// or stateless RAM pass-through (mode="passthrough", zero message persistence on disk).
type Dispatcher struct {
	db       *sql.DB
	client   *webhook.Client
	resolve  TargetResolver
	cfgMu    sync.RWMutex
	cfg      config.DeliveryConfig
	notifyCh chan struct{}
	stopCh   chan struct{}
	wg       sync.WaitGroup

	deliveredCount atomic.Int64
	failedCount    atomic.Int64
	inFlightRAM    atomic.Int64

	errMu        sync.Mutex
	recentErrors []RecentError

	seenMu   sync.Mutex
	seenRAM  map[string]time.Time
	rngMu    sync.Mutex
	rng      *rand.Rand
	baseCtx  context.Context
	started  bool
}

// NewDispatcher creates a Dispatcher backed by db (may be nil in passthrough mode; defaults to passthrough).
func NewDispatcher(db *sql.DB, client *webhook.Client, cfg config.DeliveryConfig, resolve TargetResolver) *Dispatcher {
	if client == nil {
		client = webhook.NewClient("dev")
	}
	if cfg.Mode == "" {
		cfg.Mode = config.DeliveryModePassthrough
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 12
	}
	if cfg.BaseBackoffSec <= 0 {
		cfg.BaseBackoffSec = 2
	}
	if cfg.MaxBackoffSec <= 0 {
		cfg.MaxBackoffSec = 300
	}
	return &Dispatcher{
		db:       db,
		client:   client,
		resolve:  resolve,
		cfg:      cfg,
		notifyCh: make(chan struct{}, 1),
		seenRAM:  make(map[string]time.Time),
		rng:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// UpdateConfig dynamically updates delivery settings (mode, delete_on_delivery, backoff).
func (d *Dispatcher) UpdateConfig(cfg config.DeliveryConfig) {
	d.cfgMu.Lock()
	if cfg.Mode != "" {
		d.cfg.Mode = cfg.Mode
	}
	if cfg.DeleteOnDelivery != nil {
		d.cfg.DeleteOnDelivery = cfg.DeleteOnDelivery
	}
	if cfg.MaxAttempts > 0 {
		d.cfg.MaxAttempts = cfg.MaxAttempts
	}
	if cfg.BaseBackoffSec > 0 {
		d.cfg.BaseBackoffSec = cfg.BaseBackoffSec
	}
	if cfg.MaxBackoffSec > 0 {
		d.cfg.MaxBackoffSec = cfg.MaxBackoffSec
	}
	d.cfgMu.Unlock()
}

// Start launches the background outbox delivery worker loop.
func (d *Dispatcher) Start(ctx context.Context) {
	d.cfgMu.Lock()
	if d.started {
		d.cfgMu.Unlock()
		return
	}
	d.started = true
	d.baseCtx = ctx
	d.stopCh = make(chan struct{})
	d.cfgMu.Unlock()

	if d.db != nil {
		// Recover any rows stuck in 'delivering' from an unclean crash.
		_, _ = d.db.Exec(`UPDATE outbox_events SET status = 'pending' WHERE status = 'delivering'`)
		d.wg.Add(1)
		go d.outboxLoop(ctx)
	}
}

// Stop shuts down background workers cleanly.
func (d *Dispatcher) Stop() {
	d.cfgMu.Lock()
	if !d.started {
		d.cfgMu.Unlock()
		return
	}
	d.started = false
	close(d.stopCh)
	d.cfgMu.Unlock()
	d.wg.Wait()
}

// Enqueue submits an event for delivery according to delivery.mode ("outbox" or "passthrough").
// Returns inserted=false if the event was deduplicated by idempotency_key.
func (d *Dispatcher) Enqueue(ctx context.Context, evt event.Event) (inserted bool, err error) {
	raw, err := json.Marshal(evt)
	if err != nil {
		return false, err
	}
	idempKey := evt.IdempotencyKey()
	target := d.resolveTarget(evt.ChannelID)

	d.cfgMu.RLock()
	cfg := d.cfg
	d.cfgMu.RUnlock()

	if cfg.Mode == config.DeliveryModePassthrough || d.db == nil {
		if !d.markRAMSeen(idempKey) {
			for i := range raw {
				raw[i] = 0
			}
			return false, nil
		}
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			d.deliverPassthrough(evt.ChannelID, idempKey, target, raw, cfg)
		}()
		return true, nil
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := d.db.ExecContext(ctx,
		`INSERT OR IGNORE INTO outbox_events
		 (idempotency_key, channel_id, webhook_url, payload_json, status, attempts, max_attempts, next_attempt_at, created_at)
		 VALUES (?, ?, ?, ?, 'pending', 0, ?, ?, ?)`,
		idempKey, evt.ChannelID, target.URL, string(raw), cfg.MaxAttempts, now, now,
	)
	if err != nil {
		return false, err
	}
	affected, _ := res.RowsAffected()
	if affected > 0 {
		d.wakeWorker()
		return true, nil
	}
	return false, nil
}

func (d *Dispatcher) markRAMSeen(key string) bool {
	now := time.Now().UTC()
	d.seenMu.Lock()
	defer d.seenMu.Unlock()
	if len(d.seenRAM) > 4096 {
		cutoff := now.Add(-15 * time.Minute)
		for k, ts := range d.seenRAM {
			if ts.Before(cutoff) {
				delete(d.seenRAM, k)
			}
		}
	}
	if _, exists := d.seenRAM[key]; exists {
		return false
	}
	d.seenRAM[key] = now
	return true
}

func (d *Dispatcher) deliverPassthrough(channelID, idempKey string, target config.WebhookConfig, payload []byte, cfg config.DeliveryConfig) {
	d.inFlightRAM.Add(1)
	defer func() {
		// Zero serialized webhook JSON bytes in RAM immediately upon completion.
		for i := range payload {
			payload[i] = 0
		}
		d.inFlightRAM.Add(-1)
	}()

	maxTries := 3
	if cfg.MaxAttempts > 0 && cfg.MaxAttempts < maxTries {
		maxTries = cfg.MaxAttempts
	}
	ctx := d.baseCtx
	if ctx == nil {
		ctx = context.Background()
	}

	for attempt := 1; attempt <= maxTries; attempt++ {
		if ctx.Err() != nil {
			return
		}
		liveTarget := d.resolveTarget(channelID)
		if liveTarget.URL != "" {
			target = liveTarget
		}
		res := d.client.Post(ctx, target, idempKey, payload)
		if res.Err == nil {
			d.deliveredCount.Add(1)
			return
		}
		d.failedCount.Add(1)
		d.recordError(idempKey, channelID, res.StatusCode, res.Err.Error())
		if !res.Retryable() || attempt == maxTries {
			return
		}
		// Fast in-RAM retry backoff: 1s, 2s, 4s for transient network/5xx/429 errors.
		secs := 1 << (attempt - 1)
		if secs > 4 {
			secs = 4
		}
		delay := time.Duration(secs) * time.Second
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-d.stopCh:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (d *Dispatcher) resolveTarget(channelID string) config.WebhookConfig {
	if d.resolve != nil {
		return d.resolve(channelID)
	}
	return config.WebhookConfig{}
}

func (d *Dispatcher) wakeWorker() {
	select {
	case d.notifyCh <- struct{}{}:
	default:
	}
}

func (d *Dispatcher) outboxLoop(ctx context.Context) {
	defer d.wg.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		for d.ProcessOnce(ctx) {
			if ctx.Err() != nil {
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-d.stopCh:
			return
		case <-d.notifyCh:
		case <-ticker.C:
		}
	}
}

// ProcessOnce claims and delivers up to one due outbox item (exported for deterministic tests).
func (d *Dispatcher) ProcessOnce(ctx context.Context) bool {
	if d.db == nil {
		return false
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	var (
		id          int64
		idempKey    string
		channelID   string
		fallbackURL string
		payload     string
		attempts    int
		maxAttempts int
	)
	err := d.db.QueryRowContext(ctx,
		`SELECT id, idempotency_key, channel_id, webhook_url, payload_json, attempts, max_attempts
		 FROM outbox_events
		 WHERE status = 'pending' AND next_attempt_at <= ?
		 ORDER BY id ASC LIMIT 1`, now,
	).Scan(&id, &idempKey, &channelID, &fallbackURL, &payload, &attempts, &maxAttempts)
	if err != nil {
		return false
	}

	resUpd, err := d.db.ExecContext(ctx,
		`UPDATE outbox_events SET status = 'delivering', attempts = attempts + 1 WHERE id = ? AND status = 'pending'`,
		id,
	)
	if err != nil {
		return false
	}
	if n, _ := resUpd.RowsAffected(); n == 0 {
		return false
	}
	attempts++

	target := d.resolveTarget(channelID)
	if strings.TrimSpace(target.URL) == "" {
		target.URL = fallbackURL
	}

	d.cfgMu.RLock()
	cfg := d.cfg
	d.cfgMu.RUnlock()

	postRes := d.client.Post(ctx, target, idempKey, []byte(payload))
	if postRes.Err == nil {
		d.deliveredCount.Add(1)
		if cfg.ShouldDeleteOnDelivery() {
			_, _ = d.db.ExecContext(ctx, `DELETE FROM outbox_events WHERE id = ?`, id)
		} else {
			doneAt := time.Now().UTC().Format(time.RFC3339)
			_, _ = d.db.ExecContext(ctx,
				`UPDATE outbox_events SET status = 'delivered', last_status = ?, last_error = '', delivered_at = ? WHERE id = ?`,
				postRes.StatusCode, doneAt, id,
			)
		}
		return true
	}

	d.failedCount.Add(1)
	d.recordError(idempKey, channelID, postRes.StatusCode, postRes.Err.Error())

	if !postRes.Retryable() || attempts >= maxAttempts {
		_, _ = d.db.ExecContext(ctx,
			`UPDATE outbox_events SET status = 'dead', last_status = ?, last_error = ? WHERE id = ?`,
			postRes.StatusCode, postRes.Err.Error(), id,
		)
		return true
	}

	delay := d.backoffDuration(attempts, cfg.BaseBackoffSec, cfg.MaxBackoffSec)
	nextAt := time.Now().UTC().Add(delay).Format(time.RFC3339Nano)
	_, _ = d.db.ExecContext(ctx,
		`UPDATE outbox_events SET status = 'pending', next_attempt_at = ?, last_status = ?, last_error = ? WHERE id = ?`,
		nextAt, postRes.StatusCode, postRes.Err.Error(), id,
	)
	return true
}

func (d *Dispatcher) backoffDuration(attempt, baseSec, maxSec int) time.Duration {
	if baseSec <= 0 {
		baseSec = 2
	}
	if maxSec <= 0 {
		maxSec = 300
	}
	shift := attempt - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 10 {
		shift = 10
	}
	secs := baseSec << shift
	if secs > maxSec {
		secs = maxSec
	}
	base := time.Duration(secs) * time.Second
	// Add ±25% jitter
	d.rngMu.Lock()
	jitterFactor := 0.75 + d.rng.Float64()*0.5
	d.rngMu.Unlock()
	return time.Duration(float64(base) * jitterFactor)
}

func (d *Dispatcher) recordError(idempKey, channelID string, status int, msg string) {
	if len(msg) > 240 {
		msg = msg[:240]
	}
	d.errMu.Lock()
	defer d.errMu.Unlock()
	d.recentErrors = append(d.recentErrors, RecentError{
		IdempotencyKey: idempKey,
		ChannelID:      channelID,
		StatusCode:     status,
		Error:          msg,
		At:             time.Now().UTC().Format(time.RFC3339),
	})
	if len(d.recentErrors) > 30 {
		d.recentErrors = d.recentErrors[len(d.recentErrors)-30:]
	}
}

// RetryDead re-queues all dead-letter events for immediate retry.
func (d *Dispatcher) RetryDead(ctx context.Context) (int64, error) {
	if d.db == nil {
		return 0, nil
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := d.db.ExecContext(ctx,
		`UPDATE outbox_events SET status = 'pending', attempts = 0, next_attempt_at = ? WHERE status = 'dead'`,
		now,
	)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		d.wakeWorker()
	}
	return n, nil
}

// ListRows returns up to limit recent rows from outbox_events (without payload_json to avoid leaking message bodies).
func (d *Dispatcher) ListRows(limit int) ([]Row, error) {
	if d.db == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := d.db.Query(
		`SELECT id, idempotency_key, channel_id, webhook_url, status, attempts, max_attempts, next_attempt_at, last_status, last_error, created_at, delivered_at
		 FROM outbox_events ORDER BY id DESC LIMIT ?`, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Row
	for rows.Next() {
		var r Row
		if err := rows.Scan(&r.ID, &r.IdempotencyKey, &r.ChannelID, &r.WebhookURL, &r.Status, &r.Attempts, &r.MaxAttempts, &r.NextAttemptAt, &r.LastStatus, &r.LastError, &r.CreatedAt, &r.DeliveredAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Stats returns live delivery metrics and recent errors.
func (d *Dispatcher) Stats() Stats {
	d.cfgMu.RLock()
	cfg := d.cfg
	d.cfgMu.RUnlock()

	st := Stats{
		Mode:             cfg.Mode,
		DeleteOnDelivery: cfg.ShouldDeleteOnDelivery(),
		DeliveredTotal:   d.deliveredCount.Load(),
		FailedAttempts:   d.failedCount.Load(),
	}
	if cfg.Mode == config.DeliveryModePassthrough || d.db == nil {
		st.Pending = d.inFlightRAM.Load()
	} else {
		_ = d.db.QueryRow(`SELECT COUNT(*) FROM outbox_events WHERE status IN ('pending', 'delivering')`).Scan(&st.Pending)
		_ = d.db.QueryRow(`SELECT COUNT(*) FROM outbox_events WHERE status = 'delivered'`).Scan(&st.DeliveredStored)
		_ = d.db.QueryRow(`SELECT COUNT(*) FROM outbox_events WHERE status = 'dead'`).Scan(&st.Dead)
	}

	d.errMu.Lock()
	if len(d.recentErrors) > 0 {
		st.RecentErrors = make([]RecentError, len(d.recentErrors))
		copy(st.RecentErrors, d.recentErrors)
	}
	d.errMu.Unlock()
	return st
}
