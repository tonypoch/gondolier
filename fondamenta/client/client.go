package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/tlsx"
	"gondolier/fondamenta/trace"
)

// Client is a lightweight HTTP JSON client shared across Gondolier microservices.
type Client struct {
	BaseURL    string
	HTTPClient *http.Client
	User       string
	AuthToken  string
}

// New creates a new microservice HTTP client configured with TLS/mTLS when GONDOLIER_TLS_* env vars are set.
func New(baseURL string) *Client {
	return &Client{
		BaseURL:    strings.TrimRight(baseURL, "/"),
		HTTPClient: tlsx.DefaultHTTPClient(30 * time.Second),
	}
}

// DoJSON performs an HTTP request with optional JSON body and decodes the JSON response into out.
func (c *Client) DoJSON(ctx context.Context, method, path string, in any, out any) error {
	return c.DoJSONWithHeaders(ctx, method, path, in, out, nil)
}

// DoJSONWithHeaders performs an HTTP request with custom headers.
func (c *Client) DoJSONWithHeaders(ctx context.Context, method, path string, in any, out any, headers map[string]string) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
		body = bytes.NewReader(b)
	}

	url := c.BaseURL + path
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if c.User != "" {
		req.Header.Set("X-GONDOLIER-USER", c.User)
	}
	if c.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.AuthToken)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	var spanStart time.Time
	var childTC trace.Context
	hasSpan := false
	if trace.OTLPEnabled() {
		if parentTC, ok := trace.FromContext(ctx); ok {
			childTC = trace.NewChild(parentTC)
			ctx = trace.WithContext(ctx, childTC)
			req = req.WithContext(ctx)
			spanStart = time.Now()
			hasSpan = true
		}
	}
	trace.Inject(ctx, req.Header)
	httpx.SignInternalRequest(req)

	resp, err := c.HTTPClient.Do(req)
	if hasSpan && trace.OTLPEnabled() {
		statusCode := 0
		st := trace.StatusOK
		stMsg := ""
		if err != nil {
			st = trace.StatusError
			stMsg = err.Error()
		} else if resp != nil {
			statusCode = resp.StatusCode
			if resp.StatusCode >= 500 {
				st = trace.StatusError
				stMsg = http.StatusText(resp.StatusCode)
			}
		}
		trace.RecordSpan(trace.Span{
			TraceID:      childTC.TraceID,
			SpanID:       childTC.SpanID,
			ParentSpanID: childTC.ParentSpanID,
			Name:         "HTTP " + method + " " + path,
			Kind:         trace.SpanKindClient,
			StartTime:    spanStart,
			EndTime:      time.Now(),
			Attributes: []trace.Attr{
				{Key: "http.request.method", Value: method},
				{Key: "url.full", Value: url},
				{Key: "http.response.status_code", Value: statusCode},
			},
			StatusCode:    st,
			StatusMessage: stMsg,
		})
	}
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, url, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 20<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("%s %s returned %d: %s", method, url, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode %s %s: %w", method, url, err)
		}
	}
	return nil
}

// Healthy returns true if GET /health responds with 2xx.
func (c *Client) Healthy(ctx context.Context) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
