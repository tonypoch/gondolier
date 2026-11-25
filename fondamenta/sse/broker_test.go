package sse

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBrokerPublishAndGracefulClose(t *testing.T) {
	b := NewBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %q", ct)
	}

	gotEvent := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.Contains(line, `"pipeline":"deploy"`) {
				gotEvent <- line
				return
			}
		}
	}()

	// Wait briefly for subscription to register, then publish.
	time.Sleep(30 * time.Millisecond)
	b.Publish("execution.updated", map[string]any{"pipeline": "deploy"})

	select {
	case line := <-gotEvent:
		if !strings.HasPrefix(line, "data:") {
			t.Fatalf("unexpected SSE data line: %q", line)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for published SSE event")
	}

	// Closing broker must terminate active ServeHTTP loops cleanly so httptest.Server.Close does not hang.
	b.Close()
}
