package sources

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
)

// ErrDriverDisabledInBuild is returned when a channel driver was excluded via build tags.
var ErrDriverDisabledInBuild = errors.New("sources: driver excluded by build tags")

// Type aliases to keep connector packages decoupled from registry imports.
type (
	EventSink      = event.EventSink
	PairingRequest = event.PairingRequest
	SourceStatus   = event.SourceStatus
)

// Source is the strictly read-only contract implemented by every passive channel connector.
// By design, it never exposes write, send, reply, mark-read, presence, edit, or delete operations.
type Source interface {
	ID() string
	Driver() string
	Start(ctx context.Context, emit EventSink) error
	Stop(ctx context.Context) error
	UpdateConfig(cfg config.ChannelConfig) error
	Status() SourceStatus
}

// PairableSource is implemented by connectors supporting interactive QR/code/phone pairing.
type PairableSource interface {
	Pair(ctx context.Context, req PairingRequest) (SourceStatus, error)
	Revoke(ctx context.Context) error
}

// TestableSource is implemented by connectors supporting read-only connection diagnostics.
type TestableSource interface {
	TestConnection(ctx context.Context) (string, error)
}

// GroupDiscoverableSource is implemented by connectors that can list joined groups/channels read-only.
type GroupDiscoverableSource interface {
	DiscoverGroups(ctx context.Context) ([]event.GroupRef, error)
}

// BuildDeps provides shared local infrastructure to channel driver factories.
type BuildDeps struct {
	DataDir       string
	Store         *storage.Store
	NeedAudio     func(channelID string) bool
	VoiceOnly     func(channelID string) bool
	AudioMaxBytes func(channelID string) int64
}

// DriverFactory creates a Source instance for a validated ChannelConfig.
type DriverFactory func(cfg config.ChannelConfig, deps BuildDeps) (Source, error)

var (
	regMu     sync.RWMutex
	factories = make(map[string]DriverFactory)
)

// RegisterDriver registers a channel driver factory (called from init() in build-tagged files).
func RegisterDriver(driver string, factory DriverFactory) {
	regMu.Lock()
	factories[strings.ToLower(strings.TrimSpace(driver))] = factory
	regMu.Unlock()
}

// BuildSource constructs a Source for cfg using the registered driver factory.
func BuildSource(cfg config.ChannelConfig, deps BuildDeps) (Source, error) {
	regMu.RLock()
	fn := factories[strings.ToLower(strings.TrimSpace(cfg.Driver))]
	regMu.RUnlock()
	if fn == nil {
		return nil, ErrDriverDisabledInBuild
	}
	return fn(cfg, deps)
}

// RegisteredDrivers returns the sorted list of drivers compiled into this binary.
func RegisteredDrivers() []string {
	regMu.RLock()
	defer regMu.RUnlock()
	out := make([]string, 0, len(factories))
	for k := range factories {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
