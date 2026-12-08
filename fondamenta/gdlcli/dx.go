package gdlcli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gondolier/fondamenta/client"
)

// runInitCmd scaffolds ready-to-apply Gondolier application & pipeline manifests locally.
func runInitCmd(args []string, gf globalFlags, opts Options) error {
	app := "my-service"
	image := "nginx:1.27-alpine"
	namespace := "default"
	tmpl := "basic"
	dir := "gondolier-init"
	force := false

	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "-h" || a == "--help":
			fmt.Fprintf(opts.Stdout, `Usage: %s init [flags]

Scaffold a starter Gondolier application and pipeline manifest locally.

Flags:
  --app=<name>        Application name (default: my-service)
  --image=<repo:tag>  Container image to deploy (default: nginx:1.27-alpine)
  --namespace=<ns>    Target Kubernetes namespace (default: default)
  --template=<type>   Pipeline template: basic | canary | bluegreen (default: basic)
  --dir=<path>        Output directory (default: gondolier-init)
  --force             Overwrite existing files
`, opts.ProgramName)
			return nil
		case strings.HasPrefix(a, "--app="):
			app = strings.TrimSpace(strings.TrimPrefix(a, "--app="))
		case strings.HasPrefix(a, "--image="):
			image = strings.TrimSpace(strings.TrimPrefix(a, "--image="))
		case strings.HasPrefix(a, "--namespace="):
			namespace = strings.TrimSpace(strings.TrimPrefix(a, "--namespace="))
		case strings.HasPrefix(a, "--template="):
			tmpl = strings.ToLower(strings.TrimSpace(strings.TrimPrefix(a, "--template=")))
		case strings.HasPrefix(a, "--dir="):
			dir = strings.TrimSpace(strings.TrimPrefix(a, "--dir="))
		case a == "--force":
			force = true
		default:
			return fmt.Errorf("unknown init flag: %s", a)
		}
	}

	if app == "" {
		return fmt.Errorf("--app must not be empty")
	}
	switch tmpl {
	case "basic", "canary", "bluegreen":
	default:
		return fmt.Errorf("unsupported --template %q (expected: basic, canary, bluegreen)", tmpl)
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create output dir %s: %w", dir, err)
	}

	appPayload := map[string]any{
		"name":           app,
		"email":          "platform@example.com",
		"description":    fmt.Sprintf("Managed by Gondolier (%s template)", tmpl),
		"cloudProviders": "kubernetes",
	}

	pipelinePayload := buildInitPipeline(app, image, namespace, tmpl)

	files := []struct {
		name string
		data any
	}{
		{"application.json", appPayload},
		{"pipeline.json", pipelinePayload},
	}

	written := make([]string, 0, len(files))
	for _, f := range files {
		p := filepath.Join(dir, f.name)
		if !force {
			if _, err := os.Stat(p); err == nil {
				return fmt.Errorf("file %s already exists (pass --force to overwrite)", p)
			}
		}
		b, err := json.MarshalIndent(f.data, "", "  ")
		if err != nil {
			return err
		}
		b = append(b, '\n')
		if err := os.WriteFile(p, b, 0o644); err != nil {
			return err
		}
		written = append(written, p)
	}

	pipelineName := str(pipelinePayload["name"])
	nextSteps := []string{
		fmt.Sprintf("%s app create %s", opts.ProgramName, app),
		fmt.Sprintf("%s pipeline save %s", opts.ProgramName, filepath.Join(dir, "pipeline.json")),
		fmt.Sprintf("%s pipeline execute %s %q", opts.ProgramName, app, pipelineName),
	}

	if gf.output == "table" {
		fmt.Fprintf(opts.Stdout, "Initialized Gondolier workspace in %s (template=%s)\n\nFiles:\n", dir, tmpl)
		for _, p := range written {
			fmt.Fprintf(opts.Stdout, "  - %s\n", p)
		}
		fmt.Fprintln(opts.Stdout, "\nNext steps:")
		for _, cmd := range nextSteps {
			fmt.Fprintf(opts.Stdout, "  %s\n", cmd)
		}
		return nil
	}

	return printJSON(opts.Stdout, map[string]any{
		"directory": dir,
		"app":       app,
		"template":  tmpl,
		"namespace": namespace,
		"image":     image,
		"files":     written,
		"nextSteps": nextSteps,
	})
}

func buildInitPipeline(app, image, namespace, tmpl string) map[string]any {
	deployManifest := func(deployName string, replicas int) map[string]any {
		return map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      deployName,
				"namespace": namespace,
				"labels":    map[string]any{"app": app},
			},
			"spec": map[string]any{
				"replicas": replicas,
				"selector": map[string]any{
					"matchLabels": map[string]any{"app": app},
				},
				"template": map[string]any{
					"metadata": map[string]any{
						"labels": map[string]any{"app": app},
					},
					"spec": map[string]any{
						"containers": []map[string]any{
							{
								"name":  app,
								"image": image,
								"ports": []map[string]any{{"containerPort": 80}},
							},
						},
					},
				},
			},
		}
	}

	serviceManifest := map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata": map[string]any{
			"name":      app,
			"namespace": namespace,
		},
		"spec": map[string]any{
			"selector": map[string]any{"app": app},
			"ports": []map[string]any{
				{"port": 80, "targetPort": 80},
			},
		},
	}

	switch tmpl {
	case "canary":
		return map[string]any{
			"application": app,
			"name":        "Canary Release",
			"description": "Deploy canary, judge metrics via Vedetta, approve, and promote to production.",
			"stages": []map[string]any{
				{
					"refId": "1",
					"type":  "deployManifest",
					"name":  "Deploy Canary",
					"config": map[string]any{
						"account":           "k8s-local",
						"namespaceOverride": namespace,
						"manifests":         []any{deployManifest(app+"-canary", 1), serviceManifest},
					},
				},
				{
					"refId":                "2",
					"requisiteStageRefIds": []string{"1"},
					"type":                 "vedettaCanary",
					"name":                 "Vedetta Canary Judge",
					"config": map[string]any{
						"canaryConfig": map[string]any{
							"lifetimeDuration":   "PT1M",
							"metricsAccountName": "prometheus-local",
							"scoreThresholds": map[string]any{
								"pass":     80,
								"marginal": 60,
							},
						},
					},
				},
				{
					"refId":                "3",
					"requisiteStageRefIds": []string{"2"},
					"type":                 "manualJudgment",
					"name":                 "Approve Production Promotion",
					"config": map[string]any{
						"instructions": fmt.Sprintf("Verify canary score for %s before promoting to production.", app),
					},
				},
				{
					"refId":                "4",
					"requisiteStageRefIds": []string{"3"},
					"type":                 "deployManifest",
					"name":                 "Promote Production",
					"config": map[string]any{
						"account":           "k8s-local",
						"namespaceOverride": namespace,
						"manifests":         []any{deployManifest(app, 2)},
					},
				},
			},
		}

	case "bluegreen":
		return map[string]any{
			"application": app,
			"name":        "Blue-Green Release",
			"description": "Versioned blue-green rollout with manual verification before cutover.",
			"stages": []map[string]any{
				{
					"refId": "1",
					"type":  "deployManifest",
					"name":  "Deploy Green Version",
					"config": map[string]any{
						"account":           "k8s-local",
						"namespaceOverride": namespace,
						"trafficManagement": map[string]any{
							"enabled": true,
							"options": map[string]any{
								"namespace":     namespace,
								"services":      []string{"service " + app},
								"enableTraffic": true,
								"strategy":      "redblack",
							},
						},
						"manifests": []any{deployManifest(app, 2), serviceManifest},
					},
				},
				{
					"refId":                "2",
					"requisiteStageRefIds": []string{"1"},
					"type":                 "manualJudgment",
					"name":                 "Verify Green Traffic",
					"config": map[string]any{
						"instructions": fmt.Sprintf("Confirm %s green pods are serving traffic cleanly.", app),
					},
				},
			},
		}

	default: // basic
		return map[string]any{
			"application": app,
			"name":        "Deploy to Kubernetes",
			"description": "Standard Kubernetes Deployment + Service rollout.",
			"stages": []map[string]any{
				{
					"refId": "1",
					"type":  "deployManifest",
					"name":  "Deploy Manifests",
					"config": map[string]any{
						"account":           "k8s-local",
						"namespaceOverride": namespace,
						"manifests":         []any{deployManifest(app, 2), serviceManifest},
					},
				},
			},
		}
	}
}

type doctorCheck struct {
	Name      string `json:"name"`
	Status    string `json:"status"` // PASS, WARN, FAIL
	LatencyMs int64  `json:"latencyMs"`
	Detail    string `json:"detail"`
}

// runDoctorCmd runs end-to-end diagnostic checks against Dogana, microservices, audit log, accounts, and local CLI config.
func runDoctorCmd(ctx context.Context, c *client.Client, gf globalFlags, opts Options) error {
	checks := make([]doctorCheck, 0, 6)

	// 1. Local CLI config permissions check.
	cfgPath := configPath()
	if info, err := os.Stat(cfgPath); err != nil {
		checks = append(checks, doctorCheck{
			Name:   "cli_config",
			Status: "PASS",
			Detail: fmt.Sprintf("using env/flags (no config file at %s)", cfgPath),
		})
	} else if perm := info.Mode().Perm(); perm&0o077 != 0 {
		checks = append(checks, doctorCheck{
			Name:   "cli_config",
			Status: "WARN",
			Detail: fmt.Sprintf("%s has loose permissions %04o (recommend 0600)", cfgPath, perm),
		})
	} else {
		checks = append(checks, doctorCheck{
			Name:   "cli_config",
			Status: "PASS",
			Detail: fmt.Sprintf("%s permissions %04o OK", cfgPath, perm),
		})
	}

	// 2. Dogana /health reachability.
	t0 := time.Now()
	var healthResp map[string]any
	if err := c.DoJSON(ctx, http.MethodGet, "/health", nil, &healthResp); err != nil {
		checks = append(checks, doctorCheck{
			Name:      "dogana_health",
			Status:    "FAIL",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("unreachable at %s: %v", c.BaseURL, err),
		})
	} else {
		checks = append(checks, doctorCheck{
			Name:      "dogana_health",
			Status:    "PASS",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("reachable at %s (status=%s)", c.BaseURL, str(healthResp["status"])),
		})
	}

	// 3. Control-plane microservices health (/system/services).
	t0 = time.Now()
	var svcs []map[string]any
	if err := c.DoJSON(ctx, http.MethodGet, "/system/services", nil, &svcs); err != nil {
		checks = append(checks, doctorCheck{
			Name:      "microservices",
			Status:    "FAIL",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("failed to query /system/services: %v", err),
		})
	} else {
		upCount := 0
		var down []string
		for _, s := range svcs {
			if strings.EqualFold(str(s["status"]), "UP") {
				upCount++
			} else {
				down = append(down, fmt.Sprintf("%s=%s", str(s["service"]), str(s["status"])))
			}
		}
		if len(svcs) == 0 {
			checks = append(checks, doctorCheck{
				Name:      "microservices",
				Status:    "WARN",
				LatencyMs: time.Since(t0).Milliseconds(),
				Detail:    "no services reported by /system/services",
			})
		} else if len(down) > 0 {
			checks = append(checks, doctorCheck{
				Name:      "microservices",
				Status:    "FAIL",
				LatencyMs: time.Since(t0).Milliseconds(),
				Detail:    fmt.Sprintf("%d/%d UP (degraded: %s)", upCount, len(svcs), strings.Join(down, ", ")),
			})
		} else {
			checks = append(checks, doctorCheck{
				Name:      "microservices",
				Status:    "PASS",
				LatencyMs: time.Since(t0).Milliseconds(),
				Detail:    fmt.Sprintf("%d/%d services UP", upCount, len(svcs)),
			})
		}
	}

	// 4. Audit hash-chain integrity (/audit/verify).
	t0 = time.Now()
	var auditResp map[string]any
	if err := c.DoJSON(ctx, http.MethodGet, "/audit/verify", nil, &auditResp); err != nil {
		checks = append(checks, doctorCheck{
			Name:      "audit_chain",
			Status:    "WARN",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("could not verify audit chain (requires admin role): %v", err),
		})
	} else if valid, _ := auditResp["valid"].(bool); valid {
		checks = append(checks, doctorCheck{
			Name:      "audit_chain",
			Status:    "PASS",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("hash chain intact (total=%s, lastSeq=%s)", str(auditResp["total"]), str(auditResp["lastSeq"])),
		})
	} else {
		checks = append(checks, doctorCheck{
			Name:      "audit_chain",
			Status:    "FAIL",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("audit chain verification failed: %v", auditResp),
		})
	}

	// 5. Cloud / Kubernetes credentials (/credentials).
	t0 = time.Now()
	var creds []map[string]any
	if err := c.DoJSON(ctx, http.MethodGet, "/credentials", nil, &creds); err != nil {
		checks = append(checks, doctorCheck{
			Name:      "cloud_accounts",
			Status:    "WARN",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("failed to list /credentials: %v", err),
		})
	} else if len(creds) == 0 {
		checks = append(checks, doctorCheck{
			Name:      "cloud_accounts",
			Status:    "WARN",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    "no cloud accounts configured in Vaporetto",
		})
	} else {
		names := make([]string, 0, len(creds))
		for _, cr := range creds {
			names = append(names, str(cr["name"]))
		}
		checks = append(checks, doctorCheck{
			Name:      "cloud_accounts",
			Status:    "PASS",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("%d account(s): %s", len(creds), strings.Join(names, ", ")),
		})
	}

	// 6. Vedetta canary configs (/v2/canaryConfig).
	t0 = time.Now()
	var canaryCfgs []map[string]any
	if err := c.DoJSON(ctx, http.MethodGet, "/v2/canaryConfig", nil, &canaryCfgs); err != nil {
		checks = append(checks, doctorCheck{
			Name:      "canary_configs",
			Status:    "WARN",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("failed to query /v2/canaryConfig: %v", err),
		})
	} else {
		checks = append(checks, doctorCheck{
			Name:      "canary_configs",
			Status:    "PASS",
			LatencyMs: time.Since(t0).Milliseconds(),
			Detail:    fmt.Sprintf("%d canary config(s) registered", len(canaryCfgs)),
		})
	}

	passed, warned, failed := 0, 0, 0
	for _, ch := range checks {
		switch ch.Status {
		case "PASS":
			passed++
		case "WARN":
			warned++
		case "FAIL":
			failed++
		}
	}

	if gf.output == "table" {
		rows := make([]map[string]any, 0, len(checks))
		for _, ch := range checks {
			rows = append(rows, map[string]any{
				"check":   ch.Name,
				"status":  ch.Status,
				"latency": fmt.Sprintf("%dms", ch.LatencyMs),
				"detail":  ch.Detail,
			})
		}
		if err := printTable(opts.Stdout, []string{"CHECK", "STATUS", "LATENCY", "DETAIL"}, rows, func(m map[string]any) []string {
			return []string{str(m["check"]), str(m["status"]), str(m["latency"]), str(m["detail"])}
		}); err != nil {
			return err
		}
		fmt.Fprintf(opts.Stdout, "\nSummary: %d passed, %d warnings, %d failed\n", passed, warned, failed)
	} else {
		if err := printJSON(opts.Stdout, map[string]any{
			"ok":     failed == 0,
			"passed": passed,
			"warned": warned,
			"failed": failed,
			"checks": checks,
		}); err != nil {
			return err
		}
	}

	if failed > 0 {
		return fmt.Errorf("doctor found %d failing check(s)", failed)
	}
	return nil
}

// runAccountCmd manages multi-cluster Kubernetes & cloud accounts via Dogana /credentials.
func runAccountCmd(ctx context.Context, c *client.Client, args []string, gf globalFlags, opts Options) error {
	if len(args) == 0 || args[0] == "list" {
		var out []map[string]any
		if err := c.DoJSON(ctx, http.MethodGet, "/credentials", nil, &out); err != nil {
			return err
		}
		if gf.output == "table" {
			return printTable(opts.Stdout, []string{"ACCOUNT", "TYPE", "ENV", "CONTEXT", "NAMESPACES"}, out, func(m map[string]any) []string {
				ns := "-"
				if raw, ok := m["allowedNamespaces"].([]any); ok && len(raw) > 0 {
					parts := make([]string, 0, len(raw))
					for _, x := range raw {
						parts = append(parts, str(x))
					}
					ns = strings.Join(parts, ",")
				} else if raw, ok := m["namespaces"].([]any); ok && len(raw) > 0 {
					parts := make([]string, 0, len(raw))
					for _, x := range raw {
						parts = append(parts, str(x))
					}
					ns = strings.Join(parts, ",")
				}
				return []string{str(m["name"]), str(m["type"]), str(m["environment"]), str(m["context"]), ns}
			})
		}
		return printJSON(opts.Stdout, out)
	}

	switch args[0] {
	case "add":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s account add <name> --kubeconfig=<file> [--kube-context=<ctx>] [--namespaces=ns1,ns2] [--env=dev|stage|prod] [--read=r1,r2] [--write=r1,r2]", opts.ProgramName)
		}
		name := strings.TrimSpace(args[1])
		var kcFile, ctxName, envName string
		var namespaces, readRoles, writeRoles []string
		for _, a := range args[2:] {
			switch {
			case strings.HasPrefix(a, "--kubeconfig="):
				kcFile = strings.TrimSpace(strings.TrimPrefix(a, "--kubeconfig="))
			case strings.HasPrefix(a, "--kube-context="):
				ctxName = strings.TrimSpace(strings.TrimPrefix(a, "--kube-context="))
			case strings.HasPrefix(a, "--env="):
				envName = strings.TrimSpace(strings.TrimPrefix(a, "--env="))
			case strings.HasPrefix(a, "--namespaces="):
				namespaces = splitCSV(strings.TrimPrefix(a, "--namespaces="))
			case strings.HasPrefix(a, "--read="):
				readRoles = splitCSV(strings.TrimPrefix(a, "--read="))
			case strings.HasPrefix(a, "--write="):
				writeRoles = splitCSV(strings.TrimPrefix(a, "--write="))
			default:
				return fmt.Errorf("unknown account add flag: %s", a)
			}
		}
		if kcFile == "" {
			return fmt.Errorf("--kubeconfig=<file> is required")
		}
		rawKC, err := os.ReadFile(kcFile)
		if err != nil {
			return fmt.Errorf("read kubeconfig %s: %w", kcFile, err)
		}
		if envName == "" {
			envName = "dev"
		}
		payload := map[string]any{
			"name":           name,
			"type":           "kubernetes",
			"cloudProvider":  "kubernetes",
			"environment":    envName,
			"liveKubernetes": true,
			"kubeconfig":     string(rawKC),
		}
		if ctxName != "" {
			payload["context"] = ctxName
		}
		if len(namespaces) > 0 {
			payload["namespaces"] = namespaces
			payload["allowedNamespaces"] = namespaces
		}
		perms := map[string][]string{}
		if len(readRoles) > 0 {
			perms["READ"] = readRoles
		}
		if len(writeRoles) > 0 {
			perms["WRITE"] = writeRoles
			perms["EXECUTE"] = writeRoles
		}
		if len(perms) > 0 {
			payload["permissions"] = perms
		}
		var out map[string]any
		if err := c.DoJSON(ctx, http.MethodPost, "/credentials", payload, &out); err != nil {
			return err
		}
		return printJSON(opts.Stdout, out)

	case "delete":
		if len(args) < 2 {
			return fmt.Errorf("usage: %s account delete <name>", opts.ProgramName)
		}
		if err := c.DoJSON(ctx, http.MethodDelete, "/credentials/"+args[1], nil, nil); err != nil {
			return err
		}
		return printJSON(opts.Stdout, map[string]any{"deleted": args[1]})

	default:
		return fmt.Errorf("unknown account subcommand: %s (expected: list, add, delete)", args[0])
	}
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if v := strings.TrimSpace(p); v != "" {
			out = append(out, v)
		}
	}
	return out
}
