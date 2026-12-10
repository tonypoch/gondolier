package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"gondolier/fondamenta/config"
	"gondolier/fondamenta/trace"
)

const version = "1.0.0"

func main() {
	trace.ConfigureLogging()

	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cfg := config.Default()
	cmd := os.Args[1]

	switch cmd {
	case "serve":
		if trace.InitOTLPFromEnv("gondolier") {
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				trace.ShutdownOTLP(ctx)
			}()
		}
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		host := fs.String("host", cfg.Host, "bind host")
		dataDir := fs.String("data-dir", cfg.DataDir, "persistent storage directory (empty for in-memory)")
		seed := fs.Bool("seed", true, "seed demo application, pipelines, canary config & managed delivery")
		consiglioEnabled := fs.Bool("consiglio", cfg.ConsiglioEnabled, "enable Consiglio RBAC enforcement in Dogana")
		_ = fs.Parse(os.Args[2:])

		cfg.ApplyHost(*host)
		cfg.DataDir = *dataDir
		cfg.ConsiglioEnabled = *consiglioEnabled
		if err := runAllServices(cfg, *seed); err != nil {
			slog.Error("gondolier serve failed", "err", err)
			os.Exit(1)
		}

	case "service":
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: gondolier service <archivio|vaporetto|consiglio|murano|arsenale|campanile|vedetta|doge|ancora|dogana|piazza>")
			os.Exit(1)
		}
		if trace.InitOTLPFromEnv("gondolier-" + os.Args[2]) {
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				trace.ShutdownOTLP(ctx)
			}()
		}
		if err := runSingleService(os.Args[2], cfg); err != nil {
			slog.Error("service failed", "service", os.Args[2], "err", err)
			os.Exit(1)
		}

	case "cli":
		if err := runCLI(cfg, os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}

	case "version", "-v", "--version":
		fmt.Printf("gondolier %s (Continuous Delivery Platform in Go)\n", version)

	case "help", "-h", "--help":
		printUsage()

	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`Gondolier — Continuous Delivery Platform in Go

Usage:
  gondolier serve [flags]            Start all 11 microservices + Piazza Web UI
  gondolier service <name>           Start a single microservice standalone
  gondolier cli <subcommand> ...     Run CLI operations against Dogana API
  gondolier version                  Print version information

Microservices:
  piazza (7100), dogana (7101), doge (7102), vaporetto (7103), archivio (7104),
  campanile (7105), arsenale (7106), murano (7107), consiglio (7108), vedetta (7109), ancora (7110)`)
}
