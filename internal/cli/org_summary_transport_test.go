package cli

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNativeSummaryFenceCoversFinalSocketFlushAndCancel(t *testing.T) {
	for _, block := range []bool{false, true} {
		var fenced atomic.Bool
		client, server := net.Pipe()
		defer server.Close()
		tr := sourceSummaryTransport{dial: func(context.Context) (net.Conn, error) { return client, nil }, fence: func(c context.Context, fn func(context.Context) error) error {
			fenced.Store(true)
			b, stop := context.WithTimeout(c, 90*time.Millisecond)
			defer stop()
			e := fn(b)
			fenced.Store(false)
			return e
		}, validate: func(context.Context) error { return nil }}
		ctx, stop := context.WithTimeout(t.Context(), time.Second)
		r, _ := http.NewRequestWithContext(ctx, "POST", "https://clawrouter.openclaw.ai/v1/native/openai/v1/responses", strings.NewReader("small corpus fixture"))
		result := make(chan error, 1)
		go func() {
			reply, e := tr.RoundTrip(r)
			if reply != nil {
				reply.Body.Close()
			}
			result <- e
		}()
		if !block {
			time.Sleep(12 * time.Millisecond)
			if !fenced.Load() {
				t.Fatal("small buffered request escaped the fence")
			}
			req, e := http.ReadRequest(bufio.NewReader(server))
			if e != nil {
				t.Fatal(e)
			}
			body, e := io.ReadAll(req.Body)
			if e != nil || string(body) != "small corpus fixture" {
				t.Fatal(e)
			}
			end := time.Now().Add(100 * time.Millisecond)
			for fenced.Load() && time.Now().Before(end) {
				time.Sleep(time.Millisecond)
			}
			if fenced.Load() {
				t.Fatal("blocked authorization through generation")
			}
			_, _ = io.WriteString(server, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
		}
		e := <-result
		stop()
		if block && e == nil || !block && e != nil {
			t.Fatal(block, e)
		}
		if block && errors.Is(e, context.Canceled) {
			t.Log("cancellation observed on socket")
		}
	}
}

func TestNativeSummaryPostDialWithdrawalDisclosesNoHTTPBytes(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	var withdrawn, attempt atomic.Bool
	tr := sourceSummaryTransport{dial: func(context.Context) (net.Conn, error) { withdrawn.Store(true); return client, nil },
		fence: func(c context.Context, fn func(context.Context) error) error {
			b, stop := context.WithTimeout(c, time.Second)
			defer stop()
			return fn(b)
		},
		validate: func(context.Context) error {
			if withdrawn.Load() {
				return errors.New("fixture withdrawn")
			}
			return nil
		}, attempted: func() { attempt.Store(true) }}
	r, _ := http.NewRequestWithContext(t.Context(), "POST", "https://clawrouter.openclaw.ai/v1/native/openai/v1/responses", strings.NewReader("fixture"))
	wire := make(chan int64, 1)
	go func() { n, _ := io.Copy(io.Discard, server); wire <- n }()
	_, e := tr.RoundTrip(r)
	if e == nil || attempt.Load() {
		t.Fatal("post-dial withdrawal sent HTTP")
	}
	select {
	case n := <-wire:
		if n != 0 {
			t.Fatal("HTTP bytes escaped", n)
		}
	case <-time.After(time.Second):
		t.Fatal("withdrawn socket remained open")
	}
}
