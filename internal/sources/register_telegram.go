//go:build !no_telegram

package sources

import (
	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/sources/telegram"
)

func init() {
	RegisterDriver(config.DriverTelegram, func(cfg config.ChannelConfig, deps BuildDeps) (Source, error) {
		return telegram.NewUserbot(cfg, telegram.UserbotOptions{
			Store: deps.Store,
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
