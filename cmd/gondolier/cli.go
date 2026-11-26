package main

import (
	"context"

	"gondolier/fondamenta/config"
	"gondolier/fondamenta/gdlcli"
)

func runCLI(cfg config.Config, args []string) error {
	return gdlcli.Run(cfg, args, gdlcli.Options{
		ProgramName: "gondolier cli",
		SeedFn: func(ctx context.Context, doganaURL, authToken string) error {
			return seedDemoData(ctx, doganaURL, authToken)
		},
	})
}
