//go:build !no_whatsapp

package sources

import (
	"path/filepath"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/sources/whatsapp"
)

func init() {
	RegisterDriver(config.DriverWhatsApp, func(cfg config.ChannelConfig, deps BuildDeps) (Source, error) {
		sessionPath := filepath.Join(deps.DataDir, "sessions", "wa_"+cfg.ID+".sqlite")
		return whatsapp.New(cfg, whatsapp.Options{
			SessionDBPath: sessionPath,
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
