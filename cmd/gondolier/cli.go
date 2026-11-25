package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/config"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/postgres"
)

// runCLI provides a built-in CLI client for Gondolier Dogana.
func runCLI(cfg config.Config, args []string) error {
	if len(args) == 0 {
		printCLIUsage()
		return nil
	}

	c := client.New(cfg.DoganaURL)
	c.User = "admin"
	c.AuthToken = cfg.AuthToken
	if u := os.Getenv("GONDOLIER_USER"); u != "" {
		c.User = u
	}
	ctx := context.Background()

	switch args[0] {
	case "health":
		var out any
		if err := c.DoJSON(ctx, http.MethodGet, "/system/services", nil, &out); err != nil {
			return err
		}
		return printJSON(out)

	case "seed":
		if err := seedDemoData(ctx, cfg.DoganaURL, cfg.AuthToken); err != nil {
			return err
		}
		fmt.Println(`{"seeded": true, "application": "gondolier-demo"}`)
		return nil

	case "app", "application":
		if len(args) < 2 {
			return fmt.Errorf("usage: gondolier cli app <list|get|create|delete> ...")
		}
		switch args[1] {
		case "list":
			var out any
			if err := c.DoJSON(ctx, http.MethodGet, "/applications", nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "get":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli app get <name>")
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodGet, "/applications/"+url.PathEscape(args[2]), nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "create":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli app create <name> [email]")
			}
			email := "owner@gondolier.local"
			if len(args) >= 4 {
				email = args[3]
			}
			var out any
			err := c.DoJSON(ctx, http.MethodPost, "/applications", model.Application{
				Name:  args[2],
				Email: email,
			}, &out)
			if err != nil {
				return err
			}
			return printJSON(out)
		case "delete":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli app delete <name>")
			}
			return c.DoJSON(ctx, http.MethodDelete, "/applications/"+url.PathEscape(args[2]), nil, nil)
		}

	case "pipeline":
		if len(args) < 2 {
			return fmt.Errorf("usage: gondolier cli pipeline <list|save|execute|status|approve|cancel> ...")
		}
		switch args[1] {
		case "list":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli pipeline list <app>")
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodGet, "/applications/"+url.PathEscape(args[2])+"/pipelineConfigs", nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "save":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli pipeline save <file.json>")
			}
			raw, err := os.ReadFile(args[2])
			if err != nil {
				return err
			}
			var p model.Pipeline
			if err := json.Unmarshal(raw, &p); err != nil {
				return err
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodPost, "/pipelines", p, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "execute":
			if len(args) < 4 {
				return fmt.Errorf("usage: gondolier cli pipeline execute <app> <pipelineName>")
			}
			var out any
			path := fmt.Sprintf("/pipelines/%s/%s", url.PathEscape(args[2]), url.PathEscape(args[3]))
			if err := c.DoJSON(ctx, http.MethodPost, path, model.Trigger{Type: "manual"}, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "status":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli pipeline status <executionId>")
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodGet, "/pipelines/"+url.PathEscape(args[2]), nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "approve":
			if len(args) < 4 {
				return fmt.Errorf("usage: gondolier cli pipeline approve <executionId> <stageId>")
			}
			var out any
			path := fmt.Sprintf("/pipelines/%s/stages/%s", url.PathEscape(args[2]), url.PathEscape(args[3]))
			if err := c.DoJSON(ctx, http.MethodPatch, path, map[string]any{"judgmentStatus": "continue"}, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "cancel":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli pipeline cancel <executionId>")
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodPut, "/pipelines/"+url.PathEscape(args[2])+"/cancel", nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		}

	case "cluster":
		if len(args) < 2 {
			return fmt.Errorf("usage: gondolier cli cluster list [app]")
		}
		path := "/serverGroups"
		if len(args) >= 3 {
			path = "/applications/" + url.PathEscape(args[2]) + "/clusters"
		}
		var out any
		if err := c.DoJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
			return err
		}
		return printJSON(out)

	case "canary":
		var out any
		if err := c.DoJSON(ctx, http.MethodPost, "/v2/canaries/canary", model.CanaryExecutionRequest{
			Thresholds: model.CanaryThresholds{Pass: 75, Marginal: 50},
		}, &out); err != nil {
			return err
		}
		return printJSON(out)

	case "template":
		if len(args) < 2 {
			return fmt.Errorf("usage: gondolier cli template <list|save|plan> ...")
		}
		switch args[1] {
		case "list":
			var out any
			if err := c.DoJSON(ctx, http.MethodGet, "/pipelineTemplates", nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "save":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli template save <file.json>")
			}
			raw, err := os.ReadFile(args[2])
			if err != nil {
				return err
			}
			var tpl model.PipelineTemplate
			if err := json.Unmarshal(raw, &tpl); err != nil {
				return err
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodPost, "/pipelineTemplates", tpl, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "plan":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli template plan <file.json>")
			}
			raw, err := os.ReadFile(args[2])
			if err != nil {
				return err
			}
			var p model.Pipeline
			if err := json.Unmarshal(raw, &p); err != nil {
				return err
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodPost, "/pipelineTemplates/plan", p, &out); err != nil {
				return err
			}
			return printJSON(out)
		}

	case "repo":
		if len(args) < 2 {
			return fmt.Errorf("usage: gondolier cli repo <list|sync> ...")
		}
		switch args[1] {
		case "list":
			var out any
			if err := c.DoJSON(ctx, http.MethodGet, "/pipelineRepos", nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		case "sync":
			if len(args) < 3 {
				return fmt.Errorf("usage: gondolier cli repo sync <repoId>")
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodPost, "/pipelineRepos/"+url.PathEscape(args[2])+"/sync", nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		}

	case "backup":
		return runBackupCLI(ctx, c, cfg, args[1:])

	case "delivery":
		if len(args) >= 2 && args[1] == "reconcile" {
			var out any
			if err := c.DoJSON(ctx, http.MethodPost, "/managed/reconcile", nil, &out); err != nil {
				return err
			}
			return printJSON(out)
		}
		var out any
		if err := c.DoJSON(ctx, http.MethodGet, "/managed/delivery-configs", nil, &out); err != nil {
			return err
		}
		return printJSON(out)

	default:
		printCLIUsage()
		return fmt.Errorf("unknown cli subcommand: %s", strings.Join(args, " "))
	}
	return nil
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func printCLIUsage() {
	fmt.Println(`Gondolier CLI:
  gondolier cli health
  gondolier cli app <list|get|create|delete> ...
  gondolier cli pipeline <list|save|execute|status|approve|cancel> ...
  gondolier cli template <list|save|plan> ...
  gondolier cli repo <list|sync> ...
  gondolier cli backup <export|restore|pg-export|pg-restore> ...
  gondolier cli cluster list [app]
  gondolier cli canary
  gondolier cli delivery [reconcile]`)
}

func runBackupCLI(ctx context.Context, c *client.Client, cfg config.Config, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: gondolier cli backup <export [file]|restore <file> [--mode=merge|replace] [--dry-run]|pg-export [file]|pg-restore <file> [--replace]>")
	}
	switch args[0] {
	case "export":
		var out any
		if err := c.DoJSON(ctx, http.MethodGet, "/backup/export", nil, &out); err != nil {
			return err
		}
		if len(args) >= 2 && args[1] != "-" {
			b, err := json.MarshalIndent(out, "", "  ")
			if err != nil {
				return err
			}
			return os.WriteFile(args[1], b, 0o600)
		}
		return printJSON(out)

	case "restore":
		if len(args) < 2 {
			return fmt.Errorf("usage: gondolier cli backup restore <file> [--mode=merge|replace] [--dry-run]")
		}
		raw, err := os.ReadFile(args[1])
		if err != nil {
			return err
		}
		var payload any
		if err := json.Unmarshal(raw, &payload); err != nil {
			return err
		}
		mode := "merge"
		dryRun := false
		for _, a := range args[2:] {
			if strings.HasPrefix(a, "--mode=") {
				mode = strings.TrimPrefix(a, "--mode=")
			} else if a == "--dry-run" {
				dryRun = true
			}
		}
		path := fmt.Sprintf("/backup/restore?mode=%s&dryRun=%t", url.QueryEscape(mode), dryRun)
		var out any
		if err := c.DoJSON(ctx, http.MethodPost, path, payload, &out); err != nil {
			return err
		}
		return printJSON(out)

	case "pg-export":
		if cfg.PostgresURL == "" {
			return fmt.Errorf("GONDOLIER_POSTGRES_URL is not set")
		}
		pool, err := postgres.Connect(ctx, cfg.PostgresURL, 4)
		if err != nil {
			return err
		}
		defer pool.Close()
		dump, err := pool.ExportBackup(ctx)
		if err != nil {
			return err
		}
		if len(args) >= 2 && args[1] != "-" {
			b, err := json.MarshalIndent(dump, "", "  ")
			if err != nil {
				return err
			}
			return os.WriteFile(args[1], b, 0o600)
		}
		return printJSON(dump)

	case "pg-restore":
		if len(args) < 2 {
			return fmt.Errorf("usage: gondolier cli backup pg-restore <file> [--replace]")
		}
		if cfg.PostgresURL == "" {
			return fmt.Errorf("GONDOLIER_POSTGRES_URL is not set")
		}
		raw, err := os.ReadFile(args[1])
		if err != nil {
			return err
		}
		var dump postgres.BackupDump
		if err := json.Unmarshal(raw, &dump); err != nil {
			return err
		}
		replace := false
		for _, a := range args[2:] {
			if a == "--replace" {
				replace = true
			}
		}
		pool, err := postgres.Connect(ctx, cfg.PostgresURL, 4)
		if err != nil {
			return err
		}
		defer pool.Close()
		stats, err := pool.RestoreBackup(ctx, dump, replace)
		if err != nil {
			return err
		}
		return printJSON(stats)

	default:
		return fmt.Errorf("unknown backup subcommand: %s", args[0])
	}
}
