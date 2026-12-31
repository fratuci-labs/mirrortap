//go:build !no_slack

package sources

import (
	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/sources/slack"
)

func init() {
	RegisterDriver(config.DriverSlack, func(cfg config.ChannelConfig, deps BuildDeps) (Source, error) {
		return slack.New(cfg, slack.Options{
			Cursors: deps.Store,
			NeedAudio: func() bool {
				if deps.NeedAudio != nil {
					return deps.NeedAudio(cfg.ID)
				}
				return false
			},
			AudioMaxBytes: func() int64 {
				if deps.AudioMaxBytes != nil {
					return deps.AudioMaxBytes(cfg.ID)
				}
				return 25 << 20
			},
		})
	})
}
