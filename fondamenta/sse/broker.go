package sse

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/tlsx"
)

// Message represents a Server-Sent Event payload broadcast to connected clients.
type Message struct {
	Event string         `json:"event"`
	Data  map[string]any `json:"data"`
}

// Broker fans out real-time Server-Sent Events to subscribed HTTP clients.
type Broker struct {
	mu        sync.RWMutex
	clients   map[chan []byte]struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

// NewBroker creates a new SSE pub/sub broker.
func NewBroker() *Broker {
	return &Broker{
		clients: make(map[chan []byte]struct{}),
		closed:  make(chan struct{}),
	}
}

// Close terminates all active SSE subscriber streams cleanly (useful during graceful HTTP shutdown).
func (b *Broker) Close() {
	b.closeOnce.Do(func() {
		close(b.closed)
	})
}

// Publish serializes and non-blockingly broadcasts an event to all active subscribers.
func (b *Broker) Publish(event string, data map[string]any) {
	if event == "" {
		event = "message"
	}
	if data == nil {
		data = map[string]any{}
	}
	data["ts"] = time.Now().UnixMilli()
	rawJSON, err := json.Marshal(data)
	if err != nil {
		return
	}
	frame := []byte(fmt.Sprintf("event: %s\ndata: %s\n\n", event, string(rawJSON)))

	b.mu.RLock()
	defer b.mu.RUnlock()
	for ch := range b.clients {
		select {
		case ch <- frame:
		default:
			// Drop frame for slow client instead of blocking producers.
		}
	}
}

// PublishRaw broadcasts an already-formatted SSE frame to all subscribers.
func (b *Broker) PublishRaw(frame []byte) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for ch := range b.clients {
		select {
		case ch <- frame:
		default:
		}
	}
}

// ServeHTTP handles an incoming EventSource subscription (`GET /stream`).
func (b *Broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	select {
	case <-b.closed:
		return
	default:
	}

	ch := make(chan []byte, 64)
	b.mu.Lock()
	b.clients[ch] = struct{}{}
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		delete(b.clients, ch)
		b.mu.Unlock()
	}()

	_, _ = fmt.Fprintf(w, "event: connected\ndata: {\"status\":\"ok\",\"ts\":%d}\n\n", time.Now().UnixMilli())
	flusher.Flush()

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()

	for {
		select {
		case <-b.closed:
			return
		case <-r.Context().Done():
			return
		case <-ping.C:
			_, _ = w.Write([]byte(": ping\n\n"))
			flusher.Flush()
		case frame := <-ch:
			_, _ = w.Write(frame)
			flusher.Flush()
		}
	}
}

// RelayUpstream connects to an upstream SSE endpoint (such as Doge /stream) and rebroadcasts events locally.
func (b *Broker) RelayUpstream(ctx context.Context, streamURL string) {
	if strings.TrimSpace(streamURL) == "" {
		return
	}
	cli := tlsx.DefaultHTTPClient(0)
	for {
		if ctx.Err() != nil {
			return
		}
		b.consumeOnce(ctx, cli, streamURL)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

func (b *Broker) consumeOnce(ctx context.Context, cli *http.Client, streamURL string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
	if err != nil {
		return
	}
	req.Header.Set("Accept", "text/event-stream")
	httpx.SignInternalRequest(req)
	resp, err := cli.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}

	scanner := bufio.NewScanner(resp.Body)
	var curEvent string
	var curData strings.Builder

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if curData.Len() > 0 {
				ev := curEvent
				if ev == "" {
					ev = "message"
				}
				if ev != "connected" {
					frame := fmt.Sprintf("event: %s\ndata: %s\n\n", ev, curData.String())
					b.PublishRaw([]byte(frame))
				}
			}
			curEvent = ""
			curData.Reset()
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event:") {
			curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "data:") {
			if curData.Len() > 0 {
				curData.WriteByte('\n')
			}
			curData.WriteString(strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
}
