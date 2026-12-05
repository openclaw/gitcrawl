package cli

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"time"
)

type summaryResponseBody struct {
	io.ReadCloser
	conn net.Conn
	stop func() bool
}

func (b *summaryResponseBody) Close() error {
	b.stop()
	e := b.conn.Close()
	return errors.Join(e, b.ReadCloser.Close())
}

type sourceSummaryTransport struct {
	dial      func(context.Context) (net.Conn, error)
	fence     func(context.Context, func(context.Context) error) error
	validate  func(context.Context) error
	attempted func()
}

func nativeSummaryTLS(ctx context.Context) (net.Conn, error) {
	d := tls.Dialer{NetDialer: &net.Dialer{Timeout: 3 * time.Second}, Config: &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "clawrouter.openclaw.ai", NextProtos: []string{"http/1.1"}}}
	return d.DialContext(ctx, "tcp", "clawrouter.openclaw.ai:443")
}
func (t sourceSummaryTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != "POST" || r.URL.String() != "https://clawrouter.openclaw.ai/v1/native/openai/v1/responses" {
		return nil, errors.New("native summary destination refused")
	}
	var conn net.Conn
	err := t.fence(r.Context(), func(bound context.Context) error {
		var e error
		conn, e = t.dial(bound)
		if e != nil {
			return e
		}
		deadline, ok := bound.Deadline()
		if !ok {
			return errors.New("bounded native summary dispatch required")
		}
		if e = conn.SetWriteDeadline(deadline); e != nil {
			return e
		}
		// A synchronous TLS write plus explicit final flush reaches this socket
		// before withdrawal can proceed. There is no pooled connection, redirect,
		// asynchronous HTTP body writer, automatic retransmission or retry.
		cancelled := context.AfterFunc(bound, func() { conn.Close() })
		defer cancelled()
		if budget, _ := bound.Value(orgCommitBudgetKey{}).(*orgCommitBudget); budget != nil {
			if e = budget.check(bound); e != nil {
				return e
			}
		}
		req := r.Clone(bound)
		req.Close = true
		req.Host = "clawrouter.openclaw.ai"
		req.GetBody = nil
		req.Header = req.Header.Clone()
		req.Header.Set("Accept-Encoding", "identity")
		if e = t.validate(bound); e != nil {
			return e
		}
		if e = bound.Err(); e != nil {
			return e
		}
		if budget, _ := bound.Value(orgCommitBudgetKey{}).(*orgCommitBudget); budget != nil {
			if e = budget.check(bound); e != nil {
				return e
			}
		}
		writer := bufio.NewWriter(conn)
		if t.attempted != nil {
			t.attempted()
		}
		if e = req.Write(writer); e != nil {
			return e
		}
		return writer.Flush()
	})
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		return nil, err
	}
	if conn == nil {
		return nil, errors.New("native summary transport unavailable")
	}
	if d, ok := r.Context().Deadline(); ok {
		if e := conn.SetReadDeadline(d); e != nil {
			conn.Close()
			return nil, e
		}
	}
	cancelled := context.AfterFunc(r.Context(), func() { conn.Close() })
	const maxHeaders = 64 << 10
	limiter := &io.LimitedReader{R: conn, N: maxHeaders + 1}
	reader := bufio.NewReader(limiter)
	resp, e := http.ReadResponse(reader, r)
	if e != nil || limiter.N <= 0 {
		cancelled()
		conn.Close()
		if e != nil {
			return nil, e
		}
		return nil, errors.New("native summary response headers exceeded bound")
	}
	limiter.N = 4<<20 + 64<<10 // transfer overhead; the native decoder checks the exact body limit.
	resp.Body = &summaryResponseBody{resp.Body, conn, cancelled}
	return resp, nil
}
