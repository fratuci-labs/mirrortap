//go:build !no_imap

package sources

import (
	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/sources/imap"
)

func init() {
	RegisterDriver(config.DriverIMAP, func(cfg config.ChannelConfig, deps BuildDeps) (Source, error) {
		return imap.New(cfg, imap.Options{
			Cursors: deps.Store,
			NeedAudio: func() bool {
				if deps.NeedAudio != nil {
					return deps.NeedAudio(cfg.ID)
				}
				return false
			},
			VoiceOnly: func() bool {
				if deps.VoiceOnly != nil {
					return deps.VoiceOnly(cfg.ID)
				}
				return true
			},
			AudioMaxBytes: func() int64 {
				if deps.AudioMaxBytes != nil {
					return deps.AudioMaxBytes(cfg.ID)
				}
				return 5 << 20
			},
		})
	})
}
