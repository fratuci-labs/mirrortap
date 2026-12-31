package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

// ErrNotFound is returned when a requested session or key does not exist.
var ErrNotFound = errors.New("storage: not found")

// CursorStore persists lightweight read-only protocol cursors (pts, update_id, snowflake, ts, UIDVALIDITY:UID).
type CursorStore interface {
	GetCursor(channelID, scope string) (string, error)
	SetCursor(channelID, scope, value string) error
	DeleteCursor(channelID, scope string) error
}

// Store wraps the pure-Go modernc.org/sqlite WAL database for mirrortap state.
type Store struct {
	db   *sql.DB
	path string
}

// Open opens or initializes the SQLite database at dbPath (creating parent dirs with 0700).
func Open(dbPath string) (*Store, error) {
	dbPath = strings.TrimSpace(dbPath)
	if dbPath == "" {
		return nil, errors.New("storage: dbPath is required")
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, err
	}
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)

	ddl := `
CREATE TABLE IF NOT EXISTS cursors (
    channel_id TEXT NOT NULL,
    scope      TEXT NOT NULL,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (channel_id, scope)
);

CREATE TABLE IF NOT EXISTS mtproto_sessions (
    channel_id TEXT PRIMARY KEY,
    data       BLOB NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channels (
    id          TEXT PRIMARY KEY,
    config_json TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS settings (
    key        TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    idempotency_key TEXT NOT NULL UNIQUE,
    channel_id      TEXT NOT NULL,
    webhook_url     TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL DEFAULT 12,
    next_attempt_at TEXT NOT NULL,
    last_status     INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT NOT NULL DEFAULT '',
    created_at      TEXT NOT NULL,
    delivered_at    TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_events (status, next_attempt_at);
`
	if _, err := db.Exec(ddl); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("storage: init schema: %w", err)
	}
	_ = os.Chmod(dbPath, 0o600)

	return &Store{db: db, path: dbPath}, nil
}

// DB exposes the underlying *sql.DB handle.
func (s *Store) DB() *sql.DB { return s.db }

// Path returns the filesystem path of the SQLite database.
func (s *Store) Path() string { return s.path }

// Close closes the SQLite connection cleanly.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// GetCursor reads a persisted cursor value (returns "", nil if unset).
func (s *Store) GetCursor(channelID, scope string) (string, error) {
	var val string
	err := s.db.QueryRow(
		`SELECT value FROM cursors WHERE channel_id = ? AND scope = ?`,
		strings.TrimSpace(channelID), strings.TrimSpace(scope),
	).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return val, err
}

// SetCursor upserts a protocol cursor value.
func (s *Store) SetCursor(channelID, scope, value string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.db.Exec(
		`INSERT INTO cursors (channel_id, scope, value, updated_at) VALUES (?, ?, ?, ?)
		 ON CONFLICT(channel_id, scope) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		strings.TrimSpace(channelID), strings.TrimSpace(scope), value, now,
	)
	return err
}

// DeleteCursor removes a single cursor key.
func (s *Store) DeleteCursor(channelID, scope string) error {
	_, err := s.db.Exec(
		`DELETE FROM cursors WHERE channel_id = ? AND scope = ?`,
		strings.TrimSpace(channelID), strings.TrimSpace(scope),
	)
	return err
}

// DeleteChannelCursors removes all cursors associated with a channel.
func (s *Store) DeleteChannelCursors(channelID string) error {
	_, err := s.db.Exec(`DELETE FROM cursors WHERE channel_id = ?`, strings.TrimSpace(channelID))
	return err
}

// LoadMTProtoSession reads raw MTProto session bytes for a channel.
func (s *Store) LoadMTProtoSession(ctx context.Context, channelID string) ([]byte, error) {
	var data []byte
	err := s.db.QueryRowContext(ctx,
		`SELECT data FROM mtproto_sessions WHERE channel_id = ?`,
		strings.TrimSpace(channelID),
	).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) || len(data) == 0 {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

// StoreMTProtoSession atomically persists MTProto session bytes for a channel.
func (s *Store) StoreMTProtoSession(ctx context.Context, channelID string, data []byte) error {
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO mtproto_sessions (channel_id, data, updated_at) VALUES (?, ?, ?)
		 ON CONFLICT(channel_id) DO UPDATE SET data = excluded.data, updated_at = excluded.updated_at`,
		strings.TrimSpace(channelID), data, now,
	)
	return err
}

// DeleteMTProtoSession removes stored MTProto session bytes for a channel.
func (s *Store) DeleteMTProtoSession(ctx context.Context, channelID string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM mtproto_sessions WHERE channel_id = ?`,
		strings.TrimSpace(channelID),
	)
	return err
}

// ListChannels returns all persisted ChannelConfigs sorted by id.
func (s *Store) ListChannels() ([]config.ChannelConfig, error) {
	rows, err := s.db.Query(`SELECT config_json FROM channels ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []config.ChannelConfig
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var ch config.ChannelConfig
		if err := json.Unmarshal([]byte(raw), &ch); err != nil {
			return nil, err
		}
		out = append(out, ch)
	}
	return out, rows.Err()
}

// UpsertChannel persists a ChannelConfig in SQLite.
func (s *Store) UpsertChannel(ch config.ChannelConfig) error {
	if err := config.ValidateChannel(&ch); err != nil {
		return err
	}
	raw, err := json.Marshal(ch)
	if err != nil {
		return err
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err = s.db.Exec(
		`INSERT INTO channels (id, config_json, updated_at) VALUES (?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET config_json = excluded.config_json, updated_at = excluded.updated_at`,
		ch.ID, string(raw), now,
	)
	return err
}

// DeleteChannel deletes a channel config from SQLite.
func (s *Store) DeleteChannel(channelID string) error {
	_, err := s.db.Exec(`DELETE FROM channels WHERE id = ?`, strings.TrimSpace(channelID))
	return err
}

// GetSetting loads a JSON-encoded runtime setting by key.
func (s *Store) GetSetting(key string, dst any) (bool, error) {
	var raw string
	err := s.db.QueryRow(`SELECT value_json FROM settings WHERE key = ?`, strings.TrimSpace(key)).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal([]byte(raw), dst); err != nil {
		return false, err
	}
	return true, nil
}

// SetSetting persists a JSON-encoded runtime setting by key.
func (s *Store) SetSetting(key string, val any) error {
	raw, err := json.Marshal(val)
	if err != nil {
		return err
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err = s.db.Exec(
		`INSERT INTO settings (key, value_json, updated_at) VALUES (?, ?, ?)
		 ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at`,
		strings.TrimSpace(key), string(raw), now,
	)
	return err
}
