package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/config"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/storage"
	"gondolier/fondamenta/tlsx"
	"gondolier/services/ancora"
	"gondolier/services/archivio"
	"gondolier/services/arsenale"
	"gondolier/services/campanile"
	"gondolier/services/consiglio"
	"gondolier/services/dogana"
	"gondolier/services/doge"
	"gondolier/services/murano"
	"gondolier/services/piazza"
	"gondolier/services/vaporetto"
	"gondolier/services/vedetta"
)

type runningService struct {
	name   string
	addr   string
	server *http.Server
}

func runAllServices(cfg config.Config, seedDemo bool) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.PostgresURL != "" {
		if err := storage.InitPostgres(ctx, cfg.PostgresURL); err != nil {
			return fmt.Errorf("postgres init: %w", err)
		}
		defer storage.ClosePostgres()
		slog.Info("connected shared PostgreSQL storage backend")
	}

	f50, err := archivio.New(cfg.DataDir)
	if err != nil {
		return fmt.Errorf("archivio init: %w", err)
	}
	cd, err := vaporetto.New(cfg.DataDir)
	if err != nil {
		return fmt.Errorf("vaporetto init: %w", err)
	}
	fi, err := consiglio.New(cfg.DataDir, cfg.ArchivioURL, cfg.VaporettoURL)
	if err != nil {
		return fmt.Errorf("consiglio init: %w", err)
	}
	ro, err := murano.New(cfg.DataDir)
	if err != nil {
		return fmt.Errorf("murano init: %w", err)
	}
	ig, err := arsenale.New(cfg.DataDir, cfg.CampanileURL, arsenale.RegistryInit{
		Address:       cfg.DockerRegistryURL,
		ClientAddress: cfg.DockerRegistryPullHost,
	})
	if err != nil {
		return fmt.Errorf("arsenale init: %w", err)
	}
	ec, err := campanile.New(cfg.DataDir, cfg.ArchivioURL, cfg.DogeURL)
	if err != nil {
		return fmt.Errorf("campanile init: %w", err)
	}
	ka, err := vedetta.New(cfg.DataDir, cfg.ArchivioURL, cfg.PrometheusURL)
	if err != nil {
		return fmt.Errorf("vedetta init: %w", err)
	}
	or, err := doge.New(doge.Config{
		DataDir:      cfg.DataDir,
		ArchivioURL:  cfg.ArchivioURL,
		VaporettoURL: cfg.VaporettoURL,
		CampanileURL: cfg.CampanileURL,
		ArsenaleURL:  cfg.ArsenaleURL,
		MuranoURL:    cfg.MuranoURL,
		VedettaURL:   cfg.VedettaURL,
	})
	if err != nil {
		return fmt.Errorf("doge init: %w", err)
	}
	ke, err := ancora.New(cfg.DataDir, cfg.ArchivioURL, cfg.VaporettoURL, time.Duration(cfg.AncoraIntervalMs)*time.Millisecond)
	if err != nil {
		return fmt.Errorf("ancora init: %w", err)
	}
	ga := dogana.New(cfg)
	dk, err := piazza.New(cfg.DoganaURL)
	if err != nil {
		return fmt.Errorf("piazza init: %w", err)
	}

	specs := []struct {
		name    string
		port    int
		handler http.Handler
	}{
		{"archivio", cfg.Ports.Archivio, f50.Handler()},
		{"vaporetto", cfg.Ports.Vaporetto, cd.Handler()},
		{"consiglio", cfg.Ports.Consiglio, fi.Handler()},
		{"murano", cfg.Ports.Murano, ro.Handler()},
		{"arsenale", cfg.Ports.Arsenale, ig.Handler()},
		{"campanile", cfg.Ports.Campanile, ec.Handler()},
		{"vedetta", cfg.Ports.Vedetta, ka.Handler()},
		{"doge", cfg.Ports.Doge, or.Handler()},
		{"ancora", cfg.Ports.Ancora, ke.Handler()},
		{"dogana", cfg.Ports.Dogana, ga.Handler()},
		{"piazza", cfg.Ports.Piazza, dk.Handler()},
	}

	var running []runningService
	for _, sp := range specs {
		addr := fmt.Sprintf("%s:%d", cfg.Host, sp.port)
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			shutdownAll(running, shutdownTimeout(cfg))
			return fmt.Errorf("listen %s (%s): %w", sp.name, addr, err)
		}
		srv := httpx.NewServer(addr, sp.handler)
		running = append(running, runningService{name: sp.name, addr: addr, server: srv})
		go func(name string, l net.Listener, s *http.Server) {
			if err := s.Serve(l); err != nil && err != http.ErrServerClosed {
				slog.Error("service server error", "service", name, "err", err)
			}
		}(sp.name, ln, srv)
	}

	// Start background schedulers/reconcilers
	go cd.StartSyncLoop(ctx, 3*time.Second)
	go ig.StartPoller(ctx, time.Duration(cfg.DockerPollIntervalSec)*time.Second)
	go ec.StartScheduler(ctx)
	go or.StartRecoveryLoop(ctx, 1500*time.Millisecond)
	go ke.StartReconciler(ctx)
	go ga.StartRelay(ctx)

	if seedDemo {
		if err := seedDemoData(ctx, cfg.DoganaURL, cfg.AuthToken); err != nil {
			slog.Warn("demo seed warning", "err", err)
		}
	}

	fmt.Println("=========================================================")
	fmt.Println("  Gondolier CD Platform is UP!")
	fmt.Println("=========================================================")
	fmt.Printf("  Piazza Web UI : http://%s:%d\n", cfg.Host, cfg.Ports.Piazza)
	fmt.Printf("  Dogana API    : http://%s:%d\n", cfg.Host, cfg.Ports.Dogana)
	fmt.Printf("  Doge        : http://%s:%d\n", cfg.Host, cfg.Ports.Doge)
	fmt.Printf("  Vaporetto : http://%s:%d\n", cfg.Host, cfg.Ports.Vaporetto)
	fmt.Printf("  Archivio     : http://%s:%d\n", cfg.Host, cfg.Ports.Archivio)
	fmt.Printf("  Campanile        : http://%s:%d\n", cfg.Host, cfg.Ports.Campanile)
	fmt.Printf("  Arsenale        : http://%s:%d\n", cfg.Host, cfg.Ports.Arsenale)
	fmt.Printf("  Murano       : http://%s:%d\n", cfg.Host, cfg.Ports.Murano)
	fmt.Printf("  Consiglio        : http://%s:%d\n", cfg.Host, cfg.Ports.Consiglio)
	fmt.Printf("  Vedetta     : http://%s:%d\n", cfg.Host, cfg.Ports.Vedetta)
	fmt.Printf("  Ancora        : http://%s:%d\n", cfg.Host, cfg.Ports.Ancora)
	fmt.Println("=========================================================")
	fmt.Println("Press Ctrl+C to shut down gracefully.")

	<-ctx.Done()
	slog.Info("shutting down Gondolier services...", "timeoutSec", cfg.ShutdownTimeoutSec)
	ga.Close()
	or.Close()
	shutdownAll(running, shutdownTimeout(cfg))
	return nil
}

func runSingleService(name string, cfg config.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.PostgresURL != "" && name != "piazza" {
		if err := storage.InitPostgres(ctx, cfg.PostgresURL); err != nil {
			return fmt.Errorf("postgres init (%s): %w", name, err)
		}
		defer storage.ClosePostgres()
		slog.Info("connected PostgreSQL storage backend", "service", name)
	}

	var (
		port    int
		handler http.Handler
		closeFn func()
		err     error
	)

	switch name {
	case "archivio":
		port = cfg.Ports.Archivio
		s, e := archivio.New(cfg.DataDir)
		err = e
		if e == nil {
			handler = s.Handler()
		}
	case "vaporetto":
		port = cfg.Ports.Vaporetto
		s, e := vaporetto.New(cfg.DataDir)
		err = e
		if e == nil {
			go s.StartSyncLoop(ctx, 3*time.Second)
			handler = s.Handler()
		}
	case "consiglio":
		port = cfg.Ports.Consiglio
		s, e := consiglio.New(cfg.DataDir, cfg.ArchivioURL, cfg.VaporettoURL)
		err = e
		if e == nil {
			handler = s.Handler()
		}
	case "murano":
		port = cfg.Ports.Murano
		s, e := murano.New(cfg.DataDir)
		err = e
		if e == nil {
			handler = s.Handler()
		}
	case "arsenale":
		port = cfg.Ports.Arsenale
		s, e := arsenale.New(cfg.DataDir, cfg.CampanileURL, arsenale.RegistryInit{
			Address:       cfg.DockerRegistryURL,
			ClientAddress: cfg.DockerRegistryPullHost,
		})
		err = e
		if e == nil {
			go s.StartPoller(ctx, time.Duration(cfg.DockerPollIntervalSec)*time.Second)
			handler = s.Handler()
		}
	case "campanile":
		port = cfg.Ports.Campanile
		s, e := campanile.New(cfg.DataDir, cfg.ArchivioURL, cfg.DogeURL)
		err = e
		if e == nil {
			go s.StartScheduler(ctx)
			handler = s.Handler()
		}
	case "vedetta":
		port = cfg.Ports.Vedetta
		s, e := vedetta.New(cfg.DataDir, cfg.ArchivioURL, cfg.PrometheusURL)
		err = e
		if e == nil {
			handler = s.Handler()
		}
	case "doge":
		port = cfg.Ports.Doge
		s, e := doge.New(doge.Config{
			DataDir:      cfg.DataDir,
			ArchivioURL:  cfg.ArchivioURL,
			VaporettoURL: cfg.VaporettoURL,
			CampanileURL: cfg.CampanileURL,
			ArsenaleURL:  cfg.ArsenaleURL,
			MuranoURL:    cfg.MuranoURL,
			VedettaURL:   cfg.VedettaURL,
		})
		err = e
		if e == nil {
			go s.StartRecoveryLoop(ctx, 1500*time.Millisecond)
			closeFn = s.Close
			handler = s.Handler()
		}
	case "ancora":
		port = cfg.Ports.Ancora
		s, e := ancora.New(cfg.DataDir, cfg.ArchivioURL, cfg.VaporettoURL, time.Duration(cfg.AncoraIntervalMs)*time.Millisecond)
		err = e
		if e == nil {
			go s.StartReconciler(ctx)
			handler = s.Handler()
		}
	case "dogana":
		port = cfg.Ports.Dogana
		g := dogana.New(cfg)
		go g.StartRelay(ctx)
		closeFn = g.Close
		handler = g.Handler()
	case "piazza":
		port = cfg.Ports.Piazza
		s, e := piazza.New(cfg.DoganaURL)
		err = e
		if e == nil {
			handler = s.Handler()
		}
	default:
		return fmt.Errorf("unknown service %q (valid: archivio, vaporetto, consiglio, murano, arsenale, campanile, vedetta, doge, ancora, dogana, piazza)", name)
	}
	if err != nil {
		return err
	}

	addr := fmt.Sprintf("%s:%d", cfg.Host, port)
	srv := httpx.NewServer(addr, handler)
	tlsCfg := tlsx.Config{
		CertFile:   cfg.TLSCertFile,
		KeyFile:    cfg.TLSKeyFile,
		CAFile:     cfg.TLSCAFile,
		ClientAuth: cfg.TLSClientAuth,
	}
	if tlsCfg.Enabled() {
		serverTLS, _, err := tlsx.ServerTLSConfig(tlsCfg)
		if err != nil {
			return fmt.Errorf("tls config (%s): %w", name, err)
		}
		srv.TLSConfig = serverTLS
	}

	go func() {
		<-ctx.Done()
		if closeFn != nil {
			closeFn()
		}
		sdCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout(cfg))
		defer cancel()
		_ = srv.Shutdown(sdCtx)
	}()

	if srv.TLSConfig != nil {
		slog.Info("starting Gondolier microservice with TLS", "service", name, "addr", addr, "clientAuth", tlsCfg.ClientAuth)
		if err := srv.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
			return err
		}
		return nil
	}

	slog.Info("starting Gondolier microservice", "service", name, "addr", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func shutdownTimeout(cfg config.Config) time.Duration {
	if cfg.ShutdownTimeoutSec <= 0 {
		return 5 * time.Second
	}
	return time.Duration(cfg.ShutdownTimeoutSec) * time.Second
}

func shutdownAll(services []runningService, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, rs := range services {
		wg.Add(1)
		go func(s *http.Server) {
			defer wg.Done()
			_ = s.Shutdown(ctx)
		}(rs.server)
	}
	wg.Wait()
}

func seedDemoData(ctx context.Context, doganaURL string, authToken ...string) error {
	c := client.New(doganaURL)
	c.User = "admin"
	if len(authToken) > 0 && authToken[0] != "" {
		c.AuthToken = authToken[0]
	}

	// 1. Seed Application
	_ = c.DoJSON(ctx, http.MethodPost, "/applications", model.Application{
		Name:           "gondolier-demo",
		Description:    "Sample microservice managed by Gondolier CD",
		Email:          "platform@gondolier.local",
		CloudProviders: "local,kubernetes,aws",
		InstancePort:   8080,
	}, nil)

	// 2. Seed Canary Config
	var ccResp map[string]string
	_ = c.DoJSON(ctx, http.MethodPost, "/v2/canaryConfig", model.CanaryConfig{
		Name:         "demo-http-canary",
		Description:  "Compares 5xx error rate and p99 latency using Mann-Whitney U test",
		Applications: []string{"gondolier-demo"},
		Metrics: []model.CanaryMetricConfig{
			{
				Name:           "http_5xx_rate",
				Groups:         []string{"errors"},
				AnalysisConfig: map[string]any{"canary": map[string]any{"direction": "increase", "critical": true}},
			},
			{
				Name:           "http_latency_p99_ms",
				Groups:         []string{"latency"},
				AnalysisConfig: map[string]any{"canary": map[string]any{"direction": "increase"}},
			},
		},
		Classifier: model.CanaryClassifierConfig{
			GroupWeights: map[string]float64{"errors": 60, "latency": 40},
		},
		Judge: model.CanaryJudgeConfig{Name: "MannWhitneyJudge-v1.0"},
	}, &ccResp)

	// 3. Seed Continuous Delivery Pipeline
	_ = c.DoJSON(ctx, http.MethodPost, "/pipelines", model.Pipeline{
		Name:        "Bake, Deploy & Canary",
		Application: "gondolier-demo",
		Description: "End-to-end CD pipeline: Bake -> Staging Red/Black -> Vedetta Canary",
		Triggers: []model.Trigger{
			{Type: "webhook", Source: "github", Enabled: true, PayloadConstraints: map[string]string{"branch": "main"}},
		},
		Notifications: []model.Notification{
			{Type: "slack", Address: "#deployments", Level: "pipeline", When: []string{"pipeline.complete", "pipeline.failed"}},
		},
		Stages: []model.StageConfig{
			{
				RefID: "1", Type: "bake", Name: "Bake Image",
				Config: map[string]any{"package": "gondolier-demo", "baseOs": "ubuntu-24.04", "region": "us-east-1"},
			},
			{
				RefID: "2", RequisiteStageRefIds: []string{"1"}, Type: "deploy", Name: "Deploy Staging (Blue/Green)",
				Config: map[string]any{
					"stack": "staging", "account": "local-dev", "region": "us-east-1",
					"strategy": "bluegreen", "desired": 2,
					"image":    "${ #stage('Bake Image')['outputs']['imageName'] }",
					"rollback": map[string]any{"onCanaryFailure": true},
				},
			},
			{
				RefID: "3", RequisiteStageRefIds: []string{"2"}, Type: "vedettaCanary", Name: "Automated Canary Analysis",
				Config: map[string]any{
					"canaryConfigId": ccResp["canaryConfigId"], "passThreshold": 75, "marginalThreshold": 50,
				},
			},
		},
	}, nil)

	// 4. Seed Manual Approval Pipeline
	_ = c.DoJSON(ctx, http.MethodPost, "/pipelines", model.Pipeline{
		Name:        "Promote to Production",
		Application: "gondolier-demo",
		Description: "Manual judgment dogana followed by Red/Black production rollout",
		Stages: []model.StageConfig{
			{
				RefID: "1", Type: "manualJudgment", Name: "Approve Production Release",
				Config: map[string]any{"instructions": "Confirm staging canary passed before promoting to prod."},
			},
			{
				RefID: "2", RequisiteStageRefIds: []string{"1"}, Type: "deploy", Name: "Deploy Production",
				Config: map[string]any{
					"stack": "prod", "account": "local-dev", "region": "us-east-1",
					"strategy": "redblack", "desired": 3, "image": "gondolier-demo:v1.0.0",
				},
			},
		},
	}, nil)

	// 5. Seed Managed Delivery Config (Ancora)
	_ = c.DoJSON(ctx, http.MethodPost, "/managed/delivery-configs", model.DeliveryConfig{
		Name:        "gondolier-demo-manifest",
		Application: "gondolier-demo",
		Environments: []model.DeliveryEnvironment{
			{
				Name: "test",
				Resources: []model.ManagedResource{
					{
						Kind:     "local/cluster@v1",
						Metadata: map[string]any{"name": "test-cluster"},
						Spec: map[string]any{
							"account": "local-dev", "region": "us-east-1", "stack": "test",
							"image": "gondolier-demo:v1.0.0", "desired": 2,
						},
					},
				},
			},
		},
	}, nil)

	return nil
}
