package gdlcli

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/config"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/postgres"
	"gondolier/fondamenta/tlsx"
)

// Options configures CLI execution (output writers, program name, optional seed callback).
type Options struct {
	ProgramName string
	Stdout      io.Writer
	SeedFn      func(ctx context.Context, doganaURL, authToken string) error
}

type globalFlags struct {
	output     string // "json" or "table"
	contextRef string
	url        string
	token      string
	user       string
}

// Run executes a Gondolier CLI command (shared by `gdl` and `gondolier cli`).
func Run(cfg config.Config, rawArgs []string, opts Options) error {
	if opts.ProgramName == "" {
		opts.ProgramName = "gdl"
	}
	if opts.Stdout == nil {
		opts.Stdout = os.Stdout
	}

	gf, args := extractGlobalFlags(rawArgs)
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		printUsage(opts.Stdout, opts.ProgramName)
		return nil
	}

	// Local commands do not require network access.
	if args[0] == "config" {
		return runConfigCmd(args[1:], gf, opts)
	}
	if args[0] == "init" {
		return runInitCmd(args[1:], gf, opts)
	}

	// Apply local context defaults (env vars and explicit flags take precedence).
	lc, _ := LoadLocalConfig()
	ctxName := gf.contextRef
	if ctxName == "" {
		ctxName = lc.CurrentContext
	}
	doganaURL := cfg.DoganaURL
	authToken := cfg.AuthToken
	user := "admin"
	if entry, ok := lc.Contexts[ctxName]; ok {
		if os.Getenv("GONDOLIER_DOGANA_URL") == "" && entry.DoganaURL != "" {
			doganaURL = entry.DoganaURL
		}
		if os.Getenv("GONDOLIER_AUTH_TOKEN") == "" && entry.AuthToken != "" {
			authToken = entry.AuthToken
		}
		if os.Getenv("GONDOLIER_USER") == "" && entry.User != "" {
			user = entry.User
		}
	}
	if u := os.Getenv("GONDOLIER_USER"); u != "" {
		user = u
	}
	if gf.url != "" {
		doganaURL = gf.url
	}
	if gf.token != "" {
		authToken = gf.token
	}
	if gf.user != "" {
		user = gf.user
	}

	c := client.New(doganaURL)
	c.User = user
	c.AuthToken = authToken

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch args[0] {
	case "doctor":
		return runDoctorCmd(ctx, c, gf, opts)

	case "account":
		return runAccountCmd(ctx, c, args[1:], gf, opts)

	case "health":
		var out []map[string]any
		if err := c.DoJSON(ctx, http.MethodGet, "/system/services", nil, &out); err != nil {
			return err
		}
		if gf.output == "table" {
			return printTable(opts.Stdout, []string{"SERVICE", "STATUS", "URL"}, out, func(m map[string]any) []string {
				return []string{str(m["service"]), str(m["status"]), str(m["url"])}
			})
		}
		return printJSON(opts.Stdout, out)

	case "seed":
		if opts.SeedFn == nil {
			return fmt.Errorf("seed is only available via `gondolier cli seed`")
		}
		if err := opts.SeedFn(ctx, doganaURL, authToken); err != nil {
			return err
		}
		fmt.Fprintln(opts.Stdout, `{"seeded": true, "application": "gondolier-demo"}`)
		return nil

	case "app", "application":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s app <list|get|create|delete>", opts.ProgramName)
		}
		switch args[1] {
		case "list":
			var out []map[string]any
			if err := c.DoJSON(ctx, http.MethodGet, "/applications", nil, &out); err != nil {
				return err
			}
			if gf.output == "table" {
				return printTable(opts.Stdout, []string{"NAME", "EMAIL", "DESCRIPTION"}, out, func(m map[string]any) []string {
					return []string{str(m["name"]), str(m["email"]), str(m["description"])}
				})
			}
			return printJSON(opts.Stdout, out)
		case "get":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s app get <name>", opts.ProgramName)
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodGet, "/applications/"+url.PathEscape(args[2]), nil, &out); err != nil {
				return err
			}
			return printJSON(opts.Stdout, out)
		case "create":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s app create <name> [email]", opts.ProgramName)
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
			return printJSON(opts.Stdout, out)
		case "delete":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s app delete <name>", opts.ProgramName)
			}
			return c.DoJSON(ctx, http.MethodDelete, "/applications/"+url.PathEscape(args[2]), nil, nil)
		default:
			return fmt.Errorf("unknown app subcommand: %s", args[1])
		}

	case "pipeline":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s pipeline <list|save|execute|status|logs|approve|cancel>", opts.ProgramName)
		}
		switch args[1] {
		case "list":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s pipeline list <app>", opts.ProgramName)
			}
			var out []map[string]any
			if err := c.DoJSON(ctx, http.MethodGet, "/applications/"+url.PathEscape(args[2])+"/pipelineConfigs", nil, &out); err != nil {
				return err
			}
			if gf.output == "table" {
				return printTable(opts.Stdout, []string{"ID", "NAME", "VERSION", "MANAGED_BY"}, out, func(m map[string]any) []string {
					return []string{str(m["id"]), str(m["name"]), str(m["version"]), str(m["managedBy"])}
				})
			}
			return printJSON(opts.Stdout, out)
		case "save":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s pipeline save <file.json>", opts.ProgramName)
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
			return printJSON(opts.Stdout, out)
		case "execute":
			if len(args) < 4 {
				return fmt.Errorf("usage: %s pipeline execute <app> <pipelineName>", opts.ProgramName)
			}
			var out any
			path := fmt.Sprintf("/pipelines/%s/%s", url.PathEscape(args[2]), url.PathEscape(args[3]))
			if err := c.DoJSON(ctx, http.MethodPost, path, model.Trigger{Type: "manual"}, &out); err != nil {
				return err
			}
			return printJSON(opts.Stdout, out)
		case "status":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s pipeline status <executionId>", opts.ProgramName)
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodGet, "/pipelines/"+url.PathEscape(args[2]), nil, &out); err != nil {
				return err
			}
			return printJSON(opts.Stdout, out)
		case "logs":
			return runPipelineLogs(ctx, c, args[2:], gf.output, opts)
		case "approve":
			if len(args) < 4 {
				return fmt.Errorf("usage: %s pipeline approve <executionId> <stageId>", opts.ProgramName)
			}
			var out any
			path := fmt.Sprintf("/pipelines/%s/stages/%s", url.PathEscape(args[2]), url.PathEscape(args[3]))
			if err := c.DoJSON(ctx, http.MethodPatch, path, map[string]any{"judgmentStatus": "continue"}, &out); err != nil {
				return err
			}
			return printJSON(opts.Stdout, out)
		case "cancel":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s pipeline cancel <executionId>", opts.ProgramName)
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodPut, "/pipelines/"+url.PathEscape(args[2])+"/cancel", nil, &out); err != nil {
				return err
			}
			return printJSON(opts.Stdout, out)
		default:
			return fmt.Errorf("unknown pipeline subcommand: %s", args[1])
		}

	case "audit":
		return runAuditCmd(ctx, c, args[1:], gf.output, opts)

	case "roles":
		return runRolesCmd(ctx, c, args[1:], gf.output, opts)

	case "cluster":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s cluster list [app]", opts.ProgramName)
		}
		path := "/serverGroups"
		if len(args) >= 3 {
			path = "/applications/" + url.PathEscape(args[2]) + "/clusters"
		}
		var out any
		if err := c.DoJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
			return err
		}
		return printJSON(opts.Stdout, out)

	case "canary":
		var out any
		if err := c.DoJSON(ctx, http.MethodPost, "/v2/canaries/canary", model.CanaryExecutionRequest{
			Thresholds: model.CanaryThresholds{Pass: 75, Marginal: 50},
		}, &out); err != nil {
			return err
		}
		return printJSON(opts.Stdout, out)

	case "template":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s template <list|save|plan>", opts.ProgramName)
		}
		switch args[1] {
		case "list":
			var out []map[string]any
			if err := c.DoJSON(ctx, http.MethodGet, "/pipelineTemplates", nil, &out); err != nil {
				return err
			}
			if gf.output == "table" {
				return printTable(opts.Stdout, []string{"ID", "VERSION"}, out, func(m map[string]any) []string {
					return []string{str(m["id"]), str(m["version"])}
				})
			}
			return printJSON(opts.Stdout, out)
		case "save":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s template save <file.json>", opts.ProgramName)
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
			return printJSON(opts.Stdout, out)
		case "plan":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s template plan <file.json>", opts.ProgramName)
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
			return printJSON(opts.Stdout, out)
		default:
			return fmt.Errorf("unknown template subcommand: %s", args[1])
		}

	case "repo":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s repo <list|sync>", opts.ProgramName)
		}
		switch args[1] {
		case "list":
			var out []map[string]any
			if err := c.DoJSON(ctx, http.MethodGet, "/pipelineRepos", nil, &out); err != nil {
				return err
			}
			if gf.output == "table" {
				return printTable(opts.Stdout, []string{"ID", "APP", "PROVIDER", "SLUG", "BRANCH"}, out, func(m map[string]any) []string {
					return []string{str(m["id"]), str(m["application"]), str(m["provider"]), str(m["slug"]), str(m["branch"])}
				})
			}
			return printJSON(opts.Stdout, out)
		case "sync":
			if len(args) < 3 {
				return fmt.Errorf("usage: %s repo sync <repoId>", opts.ProgramName)
			}
			var out any
			if err := c.DoJSON(ctx, http.MethodPost, "/pipelineRepos/"+url.PathEscape(args[2])+"/sync", nil, &out); err != nil {
				return err
			}
			return printJSON(opts.Stdout, out)
		default:
			return fmt.Errorf("unknown repo subcommand: %s", args[1])
		}

	case "backup":
		return runBackupCmd(ctx, c, cfg, args[1:], opts)

	case "delivery":
		if len(args) >= 2 && args[1] == "reconcile" {
			var out any
			if err := c.DoJSON(ctx, http.MethodPost, "/managed/reconcile", nil, &out); err != nil {
				return err
			}
			return printJSON(opts.Stdout, out)
		}
		var out any
		if err := c.DoJSON(ctx, http.MethodGet, "/managed/delivery-configs", nil, &out); err != nil {
			return err
		}
		return printJSON(opts.Stdout, out)

	default:
		printUsage(opts.Stdout, opts.ProgramName)
		return fmt.Errorf("unknown subcommand: %s", strings.Join(args, " "))
	}
}

func runConfigCmd(args []string, gf globalFlags, opts Options) error {
	output := gf.output
	if len(args) == 0 {
		return fmt.Errorf("usage: %s config <set-context|use-context|get-contexts|current-context>", opts.ProgramName)
	}
	lc, err := LoadLocalConfig()
	if err != nil {
		return err
	}
	switch args[0] {
	case "set-context":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s config set-context <name> --url=<doganaURL> [--token=<tok>] [--user=<user>]", opts.ProgramName)
		}
		name := args[1]
		entry := lc.Contexts[name]
		if gf.url != "" {
			entry.DoganaURL = gf.url
		}
		if gf.token != "" {
			entry.AuthToken = gf.token
		}
		if gf.user != "" {
			entry.User = gf.user
		}
		for _, a := range args[2:] {
			switch {
			case strings.HasPrefix(a, "--url="):
				entry.DoganaURL = strings.TrimPrefix(a, "--url=")
			case strings.HasPrefix(a, "--token="):
				entry.AuthToken = strings.TrimPrefix(a, "--token=")
			case strings.HasPrefix(a, "--user="):
				entry.User = strings.TrimPrefix(a, "--user=")
			}
		}
		if entry.DoganaURL == "" {
			entry.DoganaURL = "http://127.0.0.1:7101"
		}
		lc.Contexts[name] = entry
		if lc.CurrentContext == "" {
			lc.CurrentContext = name
		}
		if err := SaveLocalConfig(lc); err != nil {
			return err
		}
		return printJSON(opts.Stdout, map[string]any{"context": name, "current": lc.CurrentContext == name, "doganaUrl": entry.DoganaURL})

	case "use-context":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s config use-context <name>", opts.ProgramName)
		}
		if _, ok := lc.Contexts[args[1]]; !ok {
			return fmt.Errorf("context %q not found", args[1])
		}
		lc.CurrentContext = args[1]
		if err := SaveLocalConfig(lc); err != nil {
			return err
		}
		fmt.Fprintf(opts.Stdout, "Switched to context %q\n", args[1])
		return nil

	case "current-context":
		fmt.Fprintln(opts.Stdout, lc.CurrentContext)
		return nil

	case "get-contexts":
		names := lc.sortedContextNames()
		rows := make([]map[string]any, 0, len(names))
		for _, n := range names {
			e := lc.Contexts[n]
			cur := ""
			if n == lc.CurrentContext {
				cur = "*"
			}
			rows = append(rows, map[string]any{
				"current":   cur,
				"name":      n,
				"doganaUrl": e.DoganaURL,
				"user":      e.User,
			})
		}
		if output == "table" {
			return printTable(opts.Stdout, []string{"CURRENT", "NAME", "DOGANA_URL", "USER"}, rows, func(m map[string]any) []string {
				return []string{str(m["current"]), str(m["name"]), str(m["doganaUrl"]), str(m["user"])}
			})
		}
		return printJSON(opts.Stdout, rows)

	default:
		return fmt.Errorf("unknown config subcommand: %s", args[0])
	}
}

func runAuditCmd(ctx context.Context, c *client.Client, args []string, output string, opts Options) error {
	if len(args) > 0 && args[0] == "verify" {
		var out any
		if err := c.DoJSON(ctx, http.MethodGet, "/audit/verify", nil, &out); err != nil {
			return err
		}
		return printJSON(opts.Stdout, out)
	}
	qs := url.Values{}
	for _, a := range args {
		switch {
		case strings.HasPrefix(a, "--app="):
			qs.Set("app", strings.TrimPrefix(a, "--app="))
		case strings.HasPrefix(a, "--user="):
			qs.Set("user", strings.TrimPrefix(a, "--user="))
		case strings.HasPrefix(a, "--limit="):
			qs.Set("limit", strings.TrimPrefix(a, "--limit="))
		case strings.HasPrefix(a, "--since="):
			qs.Set("since", strings.TrimPrefix(a, "--since="))
		}
	}
	path := "/audit"
	if enc := qs.Encode(); enc != "" {
		path += "?" + enc
	}
	var out []map[string]any
	if err := c.DoJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return err
	}
	if output == "table" {
		return printTable(opts.Stdout, []string{"SEQ", "TIME", "USER", "METHOD", "ROUTE", "STATUS", "RESULT"}, out, func(m map[string]any) []string {
			return []string{str(m["seq"]), str(m["time"]), str(m["user"]), str(m["method"]), str(m["route"]), str(m["status"]), str(m["result"])}
		})
	}
	return printJSON(opts.Stdout, out)
}

func runRolesCmd(ctx context.Context, c *client.Client, args []string, output string, opts Options) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: %s roles <list|set|sync>", opts.ProgramName)
	}
	switch args[0] {
	case "list":
		var out []map[string]any
		if err := c.DoJSON(ctx, http.MethodGet, "/roles", nil, &out); err != nil {
			return err
		}
		if output == "table" {
			return printTable(opts.Stdout, []string{"USER", "ADMIN", "ROLES"}, out, func(m map[string]any) []string {
				return []string{str(m["user"]), str(m["admin"]), str(m["roles"])}
			})
		}
		return printJSON(opts.Stdout, out)
	case "set":
		if len(args) < 3 {
			return fmt.Errorf("usage: %s roles set <user> <role1,role2> [--admin]", opts.ProgramName)
		}
		user := args[1]
		var roles []string
		for _, r := range strings.Split(args[2], ",") {
			if s := strings.TrimSpace(r); s != "" {
				roles = append(roles, s)
			}
		}
		admin := false
		for _, a := range args[3:] {
			if a == "--admin" {
				admin = true
			}
		}
		var out any
		if err := c.DoJSON(ctx, http.MethodPut, "/roles/"+url.PathEscape(user), map[string]any{
			"user":  user,
			"admin": admin,
			"roles": roles,
		}, &out); err != nil {
			return err
		}
		return printJSON(opts.Stdout, out)
	case "sync":
		var out any
		if err := c.DoJSON(ctx, http.MethodPost, "/roles/sync", nil, &out); err != nil {
			return err
		}
		return printJSON(opts.Stdout, out)
	default:
		return fmt.Errorf("unknown roles subcommand: %s", args[0])
	}
}

func runPipelineLogs(ctx context.Context, c *client.Client, args []string, output string, opts Options) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: %s pipeline logs <executionId> <stageId> [--level=INFO] [--follow|-f]", opts.ProgramName)
	}
	execID, stageID := args[0], args[1]
	level := ""
	follow := false
	for _, a := range args[2:] {
		if a == "--follow" || a == "-f" {
			follow = true
		} else if strings.HasPrefix(a, "--level=") {
			level = strings.TrimPrefix(a, "--level=")
		}
	}
	path := fmt.Sprintf("/pipelines/%s/stages/%s/logs", url.PathEscape(execID), url.PathEscape(stageID))
	if level != "" {
		path += "?level=" + url.QueryEscape(level)
	}
	var resp struct {
		Logs []model.StageLog `json:"logs"`
	}
	if err := c.DoJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return err
	}
	if output == "table" || follow {
		for _, l := range resp.Logs {
			ts := time.UnixMilli(l.Timestamp).UTC().Format("15:04:05.000")
			fmt.Fprintf(opts.Stdout, "%s [%-5s] %s\n", ts, l.Level, l.Message)
		}
	} else {
		if err := printJSON(opts.Stdout, resp); err != nil {
			return err
		}
	}
	if !follow {
		return nil
	}

	// Follow live stage.log events over Dogana SSE /stream until context cancellation.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/stream", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if c.User != "" {
		req.Header.Set("X-GONDOLIER-USER", c.User)
	}
	if c.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.AuthToken)
	}
	httpCli := tlsx.DefaultHTTPClient(0)
	sseResp, err := httpCli.Do(req)
	if err != nil {
		return err
	}
	defer sseResp.Body.Close()

	sc := bufio.NewScanner(sseResp.Body)
	var curEvent string
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "event:") {
			curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			continue
		}
		if curEvent == "stage.log" && strings.HasPrefix(line, "data:") {
			raw := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			var ev struct {
				ExecutionID string         `json:"executionId"`
				StageID     string         `json:"stageId"`
				Log         model.StageLog `json:"log"`
			}
			if json.Unmarshal([]byte(raw), &ev) == nil && ev.ExecutionID == execID && ev.StageID == stageID {
				if level == "" || strings.EqualFold(ev.Log.Level, level) {
					ts := time.UnixMilli(ev.Log.Timestamp).UTC().Format("15:04:05.000")
					fmt.Fprintf(opts.Stdout, "%s [%-5s] %s\n", ts, ev.Log.Level, ev.Log.Message)
				}
			}
		}
	}
	return nil
}

func runBackupCmd(ctx context.Context, c *client.Client, cfg config.Config, args []string, opts Options) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: %s backup <export [file]|restore <file> [--mode=merge|replace] [--dry-run]|pg-export [file]|pg-restore <file> [--replace]>", opts.ProgramName)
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
		return printJSON(opts.Stdout, out)

	case "restore":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s backup restore <file> [--mode=merge|replace] [--dry-run]", opts.ProgramName)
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
		return printJSON(opts.Stdout, out)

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
		return printJSON(opts.Stdout, dump)

	case "pg-restore":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s backup pg-restore <file> [--replace]", opts.ProgramName)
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
		return printJSON(opts.Stdout, stats)

	default:
		return fmt.Errorf("unknown backup subcommand: %s", args[0])
	}
}

func extractGlobalFlags(rawArgs []string) (globalFlags, []string) {
	gf := globalFlags{output: "json"}
	rest := make([]string, 0, len(rawArgs))
	for i := 0; i < len(rawArgs); i++ {
		a := rawArgs[i]
		switch {
		case a == "-o" && i+1 < len(rawArgs):
			gf.output = strings.ToLower(rawArgs[i+1])
			i++
		case strings.HasPrefix(a, "-o="):
			gf.output = strings.ToLower(strings.TrimPrefix(a, "-o="))
		case strings.HasPrefix(a, "--output="):
			gf.output = strings.ToLower(strings.TrimPrefix(a, "--output="))
		case strings.HasPrefix(a, "--context="):
			gf.contextRef = strings.TrimPrefix(a, "--context=")
		case strings.HasPrefix(a, "--dogana-url="):
			gf.url = strings.TrimPrefix(a, "--dogana-url=")
		case strings.HasPrefix(a, "--token="):
			gf.token = strings.TrimPrefix(a, "--token=")
		case strings.HasPrefix(a, "--user="):
			gf.user = strings.TrimPrefix(a, "--user=")
		default:
			rest = append(rest, a)
		}
	}
	return gf, rest
}

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func printTable(w io.Writer, headers []string, rows []map[string]any, extract func(map[string]any) []string) error {
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, strings.Join(headers, "\t"))
	for _, r := range rows {
		fmt.Fprintln(tw, strings.Join(extract(r), "\t"))
	}
	return tw.Flush()
}

func str(v any) string {
	if v == nil {
		return "-"
	}
	switch x := v.(type) {
	case string:
		if x == "" {
			return "-"
		}
		return x
	case float64:
		if x == float64(int64(x)) {
			return fmt.Sprintf("%d", int64(x))
		}
		return fmt.Sprintf("%g", x)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func printUsage(w io.Writer, prog string) {
	fmt.Fprintf(w, `Gondolier CLI (%s):
  %s [-o table|json] [--context=<name>] [--dogana-url=<url>] [--token=<tok>] [--user=<user>] <command>

Commands:
  config <set-context|use-context|get-contexts|current-context> ...
  init [--app=<name>] [--image=<img:tag>] [--namespace=<ns>] [--template=basic|canary|bluegreen] [--dir=<path>] [--force]
  doctor
  health
  app <list|get|create|delete> ...
  pipeline <list|save|execute|status|logs|approve|cancel> ...
  template <list|save|plan> ...
  repo <list|sync> ...
  audit [list|verify] [--app=...] [--user=...] [--limit=...]
  roles <list|set|sync> ...
  backup <export|restore|pg-export|pg-restore> ...
  account <list|add|delete> ...
  cluster list [app]
  canary
  delivery [reconcile]
`, prog, prog)
}
