package piazza

import (
	"embed"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/tlsx"
)

//go:embed static/index.html static/app.js
var staticFS embed.FS

// Server serves Gondolier's embedded Piazza Web UI and reverse-proxies /api/* to Dogana.
type Server struct {
	startedAt   time.Time
	doganaProxy *httputil.ReverseProxy
	mux         *http.ServeMux
}

// New creates a new Piazza UI server proxying API requests to doganaURL.
func New(doganaURL string) (*Server, error) {
	u, err := url.Parse(doganaURL)
	if err != nil {
		return nil, err
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	proxy.Transport = tlsx.DefaultTransport()
	proxy.FlushInterval = -1
	origDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		origDirector(req)
		req.URL.Path = strings.TrimPrefix(req.URL.Path, "/api")
		if req.URL.Path == "" {
			req.URL.Path = "/"
		}
		req.Host = u.Host
	}

	s := &Server{
		startedAt:   time.Now(),
		doganaProxy: proxy,
		mux:         http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
			Service: "piazza",
			Status:  "UP",
			Version: "1.0.0",
			Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
		})
	})
	s.mux.Handle("/api/", s.doganaProxy)
	s.mux.HandleFunc("GET /app.js", s.serveAppJS)
	s.mux.HandleFunc("/", s.serveIndex)
	return s, nil
}

// Handler returns the wrapped HTTP handler for Piazza.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("piazza", s.mux)
}

func (s *Server) serveAppJS(w http.ResponseWriter, r *http.Request) {
	data, err := staticFS.ReadFile("static/app.js")
	if err != nil {
		http.Error(w, "UI script missing", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) serveIndex(w http.ResponseWriter, r *http.Request) {
	data, err := staticFS.ReadFile("static/index.html")
	if err != nil {
		http.Error(w, "UI asset missing", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}
