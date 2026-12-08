package natsjs

import "log/slog"

func UnvalidatedSettings(options ConnOptions) ConnSettings {
	return ConnSettings{
		options: &settled{
			ConnOptions: options,
			logger:      slog.New(slog.DiscardHandler),
		},
	}
}
