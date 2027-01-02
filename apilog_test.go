//go:build signal

package signalclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/coder/websocket"
	prefixed "github.com/matterbridge/logrus-prefixed-formatter"
	"github.com/rs/zerolog"
	"github.com/sirupsen/logrus"
)

func newCapturedClientLoggers(t *testing.T) (*Client, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()

	var baseBuf, apiBuf bytes.Buffer

	c := New(Credentials{})

	for _, l := range []*logrus.Logger{c.rootLogger, c.rootAPILogger} {
		if tf, ok := l.Formatter.(*prefixed.TextFormatter); ok {
			tf.ForceFormatting = true
			tf.DisableColors = true
		}
	}

	c.rootLogger.SetOutput(&baseBuf)
	c.rootAPILogger.SetOutput(&apiBuf)

	return c, &baseBuf, &apiBuf
}

func TestSessionZerologBenignWSDisconnectDowngrade(t *testing.T) {
	t.Parallel()

	goingAwayIdle := fmt.Errorf(
		"error in readLoop: error reading message: failed to read protobuf message: failed to get reader: received close frame: %w",
		websocket.CloseError{Code: websocket.StatusGoingAway, Reason: "Connection Idle Timeout"},
	)
	goingAwayShutdown := fmt.Errorf(
		"error in readLoop: received close frame: %w",
		websocket.CloseError{Code: websocket.StatusGoingAway, Reason: "Container being shut down"},
	)
	serviceRestart := fmt.Errorf(
		"error in readLoop: received close frame: %w",
		websocket.CloseError{Code: websocket.StatusServiceRestart, Reason: "restarting"},
	)
	normalClosure := fmt.Errorf(
		"error in writeLoop: received close frame: %w",
		websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: ""},
	)
	logoutSentClose := errors.New("error in readLoop: sent close frame: use of closed network connection")
	logoutClosedConn := errors.New("error in readLoop: read tcp: use of closed network connection")
	logoutCanceled := fmt.Errorf("error in readLoop: %w", context.Canceled)

	cases := []struct {
		name    string
		msg     string
		err     error
		closing bool
	}{
		{name: "authed going away idle timeout", msg: authedWSDisconnected, err: goingAwayIdle},
		{name: "unauthed going away idle timeout", msg: unauthedWSDisconnected, err: goingAwayIdle},
		{name: "authed going away container shutdown", msg: authedWSDisconnected, err: goingAwayShutdown},
		{name: "authed service restart", msg: authedWSDisconnected, err: serviceRestart},
		{name: "unauthed service restart", msg: unauthedWSDisconnected, err: serviceRestart},
		{name: "authed normal closure", msg: authedWSDisconnected, err: normalClosure},
		{name: "authed forced reconnect", msg: authedWSDisconnected, err: web.ErrForcedReconnect},
		{name: "unauthed forced reconnect", msg: unauthedWSDisconnected, err: web.ErrForcedReconnect},
		{name: "logout sent close frame", msg: authedWSDisconnected, err: logoutSentClose, closing: true},
		{name: "logout closed network conn", msg: unauthedWSDisconnected, err: logoutClosedConn, closing: true},
		{name: "logout context canceled", msg: authedWSDisconnected, err: logoutCanceled, closing: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c, baseBuf, apiBuf := newCapturedClientLoggers(t)
			c.closing.Store(tc.closing)

			zlog := newSessionZerologger(c.logger, c.apiLogger, &c.closing).
				With().Str(jsonFieldAction, startReceiveLoopsScope).Logger()

			// At default levels (signalclient=INFO, API=ERROR), benign WS closes are silent.
			zlog.Err(tc.err).Msg(tc.msg)

			if baseBuf.Len() != 0 {
				t.Fatalf("expected base log empty at INFO, got %q", baseBuf.String())
			}

			if apiBuf.Len() != 0 {
				t.Fatalf("expected API log empty at default ERROR, got %q", apiBuf.String())
			}

			// Raising base log level to DEBUG dynamically surfaces downgraded closes on signalclient
			// (without requiring ClientAPILogLevel=debug or a reconnect).
			c.SetLogLevel("debug")
			zlog.Err(tc.err).Msg(tc.msg)

			baseOut := baseBuf.String()
			if !strings.Contains(baseOut, "DEBUG") || !strings.Contains(baseOut, logPrefix+": [signalmeow/"+startReceiveLoopsScope+"] "+tc.msg+": ") {
				t.Fatalf("expected formatted DEBUG base log, got %q", baseOut)
			}

			if strings.Contains(baseOut, `{"level":`) {
				t.Fatalf("expected human-readable log instead of raw JSON, got %q", baseOut)
			}

			if apiBuf.Len() != 0 {
				t.Fatalf("expected benign WS disconnect not routed to API logger, got %q", apiBuf.String())
			}
		})
	}
}

func TestSessionZerologGenuineErrorsRemainErrorLevel(t *testing.T) {
	t.Parallel()

	pingTimeoutNormalClose := fmt.Errorf(
		"error in readLoop: received close frame: %w",
		websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "Ping timeout"},
	)
	policyViolation := fmt.Errorf(
		"error in readLoop: received close frame: %w",
		websocket.CloseError{Code: websocket.StatusPolicyViolation, Reason: "banned"},
	)
	internalErrClose := fmt.Errorf(
		"error in readLoop: received close frame: %w",
		websocket.CloseError{Code: websocket.StatusInternalError, Reason: "server boom"},
	)
	abnormalClosure := fmt.Errorf(
		"error in readLoop: received close frame: %w",
		websocket.CloseError{Code: websocket.StatusAbnormalClosure, Reason: ""},
	)

	cases := []struct {
		name     string
		msg      string
		err      error
		wantBase bool
	}{
		{name: "ws unexpected EOF", msg: authedWSDisconnected, err: errors.New("error in readLoop: EOF"), wantBase: true},
		{name: "ws dial timeout", msg: authedWSDisconnected, err: errors.New("transient error opening websocket: i/o timeout"), wantBase: true},
		{name: "ws http 503", msg: unauthedWSDisconnected, err: errors.New("error opening websocket: 503 Service Unavailable"), wantBase: true},
		{name: "ws policy violation", msg: authedWSDisconnected, err: policyViolation, wantBase: true},
		{name: "ws internal error", msg: authedWSDisconnected, err: internalErrClose, wantBase: true},
		{name: "ws abnormal closure", msg: authedWSDisconnected, err: abnormalClosure, wantBase: true},
		{name: "ws ping timeout close", msg: authedWSDisconnected, err: pingTimeoutNormalClose, wantBase: true},
		{name: "ws sent close when not closing", msg: authedWSDisconnected, err: errors.New("error in readLoop: sent close frame: use of closed network connection"), wantBase: true},
		{name: "ws disconnect empty error", msg: authedWSDisconnected, err: nil, wantBase: true},
		{name: "ws logged out", msg: "Authed websocket logged out", err: errors.New("401 Unauthorized opening websocket, we are logged out"), wantBase: true},
		{name: "ws error event", msg: "Authed websocket error", err: errors.New("unexpected status opening websocket: 400 Bad Request"), wantBase: true},
		{name: "ws fatal error", msg: "Authed websocket fatal error", err: errors.New("too many websocket errors (501)"), wantBase: true},
		{name: "ws ping failure", msg: "Failed to send ping", err: context.DeadlineExceeded, wantBase: true},
		{name: "non-ws decryption error", msg: "Error handling decrypted result", err: errors.New("bad mac"), wantBase: false},
		{name: "non-ws spoofed going away error", msg: "Error handling decrypted result", err: errors.New("Authed websocket disconnected received close frame: status = StatusGoingAway"), wantBase: false},
		{name: "non-ws capabilities rpc error", msg: "Failed to register capabilities", err: errors.New("status: 500"), wantBase: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c, baseBuf, apiBuf := newCapturedClientLoggers(t)
			zlog := newSessionZerologger(c.logger, c.apiLogger, &c.closing).
				With().Str(jsonFieldAction, startReceiveLoopsScope).Logger()

			evt := zlog.Error()
			if tc.err != nil {
				evt = evt.Err(tc.err)
			}

			evt.Msg(tc.msg)

			wantBuf, otherBuf, wantPrefix := apiBuf, baseBuf, apiLogPrefix
			if tc.wantBase {
				wantBuf, otherBuf, wantPrefix = baseBuf, apiBuf, logPrefix
			}

			out := wantBuf.String()
			if !strings.Contains(out, "ERROR") || !strings.Contains(out, wantPrefix+": [signalmeow/") || !strings.Contains(out, tc.msg) {
				t.Fatalf("expected ERROR on %s logger for %q, got want=%q other=%q", wantPrefix, tc.msg, out, otherBuf.String())
			}

			if otherBuf.Len() != 0 {
				t.Fatalf("expected %q not routed to other logger, got %q", tc.msg, otherBuf.String())
			}
		})
	}
}

func TestSessionZerologWSLifecycleRoutingAndDemotion(t *testing.T) {
	t.Parallel()

	t.Run("default INFO suppresses routine WS info chatter but keeps WS warnings", func(t *testing.T) {
		t.Parallel()

		c, baseBuf, apiBuf := newCapturedClientLoggers(t)
		zlog := newSessionZerologger(c.logger, c.apiLogger, &c.closing).
			With().Str(jsonFieldAction, startReceiveLoopsScope).Logger()

		// Routine WS Info lifecycle events are suppressed at default INFO.
		zlog.Info().Msg("Authed websocket connecting")
		zlog.Info().Msg("Authed websocket connected")
		zlog.Info().Msg("Both websockets connected")
		zlog.Info().Msg("readLoop exited")
		zlog.Info().Msg("Authed websocket clean shutdown")

		if baseBuf.Len() != 0 || apiBuf.Len() != 0 {
			t.Fatalf("expected silent WS info chatter at default INFO, got base=%q api=%q", baseBuf.String(), apiBuf.String())
		}

		// Non-WS warnings are dropped when API logger is at default ERROR.
		zlog.Warn().Int("retry_count", 1).Msg("Received nil response, retrying recursively")

		if baseBuf.Len() != 0 || apiBuf.Len() != 0 {
			t.Fatalf("expected non-WS warn suppressed at default API ERROR, got base=%q api=%q", baseBuf.String(), apiBuf.String())
		}

		// WS lifecycle warnings route to signalclient at WARN.
		connLog := zlog.With().Str(jsonFieldLoop, "signal_websocket_connect_loop").Str("websocket_type", "authed").Logger()
		connLog.Warn().Strs("alerts", []string{"idle-primary-device"}).Msg("Signal server sent alerts when opening websocket")

		baseOut := baseBuf.String()
		if !strings.Contains(baseOut, "WARN") ||
			!strings.Contains(baseOut, logPrefix+`: [signalmeow/signal_websocket_connect_loop] Signal server sent alerts when opening websocket (alerts=["idle-primary-device"] websocket_type=authed)`) {
			t.Fatalf("unexpected WS warning output: %q", baseOut)
		}

		if apiBuf.Len() != 0 {
			t.Fatalf("expected WS warning not routed to API logger, got %q", apiBuf.String())
		}
	})

	t.Run("base DEBUG shows demoted WS info without enabling non-WS API debug logs", func(t *testing.T) {
		t.Parallel()

		c, baseBuf, apiBuf := newCapturedClientLoggers(t)
		c.SetLogLevel("debug")

		zlog := newSessionZerologger(c.logger, c.apiLogger, &c.closing).
			With().Str(jsonFieldAction, startReceiveLoopsScope).Logger()

		zlog.Info().Msg("Both websockets connected")

		// Non-WS debug/info/warn logs inherit action="start receive loops" or
		// loop="signal_websocket_read_loop" and must still route to API logger (dropped at ERROR).
		readLog := zlog.With().Str(jsonFieldLoop, "signal_websocket_read_loop").Logger()
		readLog.Debug().Uint64("response_id", 7).Uint32("response_status", 200).Msg("Received WS response")

		handlerLog := zlog.With().Str(jsonFieldHandler, "incoming request handler").Logger()
		handlerLog.Debug().Bool("unencrypted", false).Msg("Decrypted message")

		baseOut := baseBuf.String()
		if !strings.Contains(baseOut, "DEBUG") || !strings.Contains(baseOut, "[signalmeow/start receive loops] Both websockets connected") {
			t.Fatalf("expected demoted WS info at DEBUG on base logger, got %q", baseOut)
		}

		if strings.Contains(baseOut, "Received WS response") || strings.Contains(baseOut, "Decrypted message") {
			t.Fatalf("non-WS logs leaked onto base logger: %q", baseOut)
		}

		if apiBuf.Len() != 0 {
			t.Fatalf("expected non-WS debug logs dropped when API level is ERROR, got %q", apiBuf.String())
		}
	})

	t.Run("API DEBUG receives RPC/WS frame logs while WS lifecycle stays on base logger", func(t *testing.T) {
		t.Parallel()

		c, baseBuf, apiBuf := newCapturedClientLoggers(t)
		c.SetLogAPICalls("debug")

		zlog := newSessionZerologger(c.logger, c.apiLogger, &c.closing).
			With().Str(jsonFieldAction, startReceiveLoopsScope).Logger()

		readLog := zlog.With().Str(jsonFieldLoop, "signal_websocket_read_loop").Logger()
		readLog.Debug().Uint64("response_id", 42).Uint32("response_status", 200).Msg("Received WS response")
		zlog.Info().Msg("Authed websocket connected")

		apiOut := apiBuf.String()
		if !strings.Contains(apiOut, apiLogPrefix+": [signalmeow/signal_websocket_read_loop] Received WS response (response_id=42 response_status=200)") {
			t.Fatalf("expected WS RPC log on API logger, got %q", apiOut)
		}

		if baseBuf.Len() != 0 {
			t.Fatalf("expected WS Info stayed silent on INFO base logger, got %q", baseBuf.String())
		}
	})
}

func TestFormatSignalmeowLog(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "ws disconnect with action scope",
			in:   `{"level":"error","action":"start receive loops","error":"error in readLoop: received close frame: status = StatusGoingAway and reason = \"Connection Idle Timeout\"","message":"Authed websocket disconnected"}`,
			want: `[signalmeow/start receive loops] Authed websocket disconnected: error in readLoop: received close frame: status = StatusGoingAway and reason = "Connection Idle Timeout"`,
		},
		{
			name: "loop collapses outer start receive loops action",
			in:   `{"level":"warn","action":"start receive loops","loop":"signal_websocket_connect_loop","websocket_type":"authed","backoff":10000,"message":"Failed to connect, waiting to retry..."}`,
			want: `[signalmeow/signal_websocket_connect_loop] Failed to connect, waiting to retry... (backoff=10000 websocket_type=authed)`,
		},
		{
			name: "specific action takes precedence over handler and preserves large uint64",
			in:   `{"level":"debug","handler":"incoming request handler","action":"send HTTP request","method":"GET","url":"https://chat.signal.org/v2/config?a=1","status_code":200,"envelope_timestamp":1767225595123,"message":"Received HTTP response"}`,
			want: `[signalmeow/send HTTP request] Received HTTP response (envelope_timestamp=1767225595123 handler="incoming request handler" method=GET status_code=200 url="https://chat.signal.org/v2/config?a=1")`,
		},
		{
			name: "libsignal component scope",
			in:   `{"level":"debug","component":"libsignal","file":"session.rs","line":42,"message":"ratchet stepped"}`,
			want: `[signalmeow/libsignal] ratchet stepped (file=session.rs line=42)`,
		},
		{
			name: "plain message without scope omits null and empty fields",
			in:   `{"level":"trace","time":"2027-01-01T00:00:00Z","empty":"","nothing":null,"message":"ws-trace-frame"}`,
			want: `[signalmeow] ws-trace-frame`,
		},
		{
			name: "error without message",
			in:   `{"level":"error","error":"broken pipe"}`,
			want: `[signalmeow] broken pipe`,
		},
		{
			name: "fields only without message or error",
			in:   `{"level":"debug","status_code":204,"ok":true}`,
			want: `[signalmeow] ok=true status_code=204`,
		},
		{
			name: "empty metadata object returns empty string",
			in:   `{"level":"info","empty":"","nothing":null}`,
			want: "",
		},
		{
			name: "non-json plain text fallback",
			in:   `plain text message`,
			want: `[signalmeow] plain text message`,
		},
		{
			name: "malformed json fallback",
			in:   `{"level":"error",broken`,
			want: `[signalmeow] {"level":"error",broken`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := formatSignalmeowLog([]byte(tc.in))
			if got != tc.want {
				t.Fatalf("formatSignalmeowLog(%s)\n got: %q\nwant: %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestLogrusWriterEdgeCasesAndKeyOrder(t *testing.T) {
	t.Parallel()

	// Non-trailing "message" key order in JSON still classifies and downgrades.
	c, baseBuf, apiBuf := newCapturedClientLoggers(t)
	w := logrusWriter{wsEntry: c.logger, apiEntry: c.apiLogger, closing: &c.closing}

	nonTrailing := []byte(`{"message":"Authed websocket disconnected","error":"forced reconnect","level":"error"}` + "\n")

	n, err := w.WriteLevel(zerolog.ErrorLevel, nonTrailing)
	if err != nil || n != len(nonTrailing) {
		t.Fatalf("WriteLevel returned (%d, %v), want (%d, nil)", n, err, len(nonTrailing))
	}

	if baseBuf.Len() != 0 || apiBuf.Len() != 0 {
		t.Fatalf("expected non-trailing forced reconnect silent at INFO, got base=%q api=%q", baseBuf.String(), apiBuf.String())
	}

	// Single-entry newZerologger(apiEntry) still downgrades benign WS disconnects.
	apiOnlyZlog := newZerologger(c.apiLogger)
	apiOnlyZlog.Err(web.ErrForcedReconnect).Msg(authedWSDisconnected)

	if apiBuf.Len() != 0 {
		t.Fatalf("expected benign WS disconnect silent on api-only zerologger at ERROR, got %q", apiBuf.String())
	}

	// Write() delegates to Debug level on API logger.
	c.SetLogAPICalls("debug")

	raw := []byte("fallback debug write\n")

	n, err = w.Write(raw)
	if err != nil || n != len(raw) {
		t.Fatalf("Write returned (%d, %v), want (%d, nil)", n, err, len(raw))
	}

	if !strings.Contains(apiBuf.String(), "[signalmeow] fallback debug write") {
		t.Fatalf("expected formatted fallback Write output, got %q", apiBuf.String())
	}

	// Nil entries and empty payloads do not panic and preserve io.Writer byte count.
	nilWriter := logrusWriter{}
	payload := []byte(`{"level":"error","message":"anything"}`)

	n, err = nilWriter.WriteLevel(zerolog.ErrorLevel, payload)
	if err != nil || n != len(payload) {
		t.Fatalf("nil writer returned (%d, %v), want (%d, nil)", n, err, len(payload))
	}

	ws := []byte("   \n")

	n, err = w.WriteLevel(zerolog.ErrorLevel, ws)
	if err != nil || n != len(ws) {
		t.Fatalf("whitespace write returned (%d, %v), want (%d, nil)", n, err, len(ws))
	}
}

func TestLogrusWriterZeroAllocFilteredFastPath(t *testing.T) {
	c := New(Credentials{})
	c.rootLogger.SetOutput(io.Discard)
	c.rootAPILogger.SetOutput(io.Discard)
	c.SetLogLevel("debug")

	w := logrusWriter{wsEntry: c.logger, apiEntry: c.apiLogger, closing: &c.closing}
	nonWSDebug := []byte(`{"level":"debug","action":"start receive loops","loop":"signal_websocket_read_loop","response_id":9,"response_status":200,"message":"Received WS response"}` + "\n")

	allocs := testing.AllocsPerRun(200, func() {
		_, _ = w.WriteLevel(zerolog.DebugLevel, nonWSDebug)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op for filtered non-WS debug event, got %.2f", allocs)
	}

	c.SetLogLevel("info")

	wsInfo := []byte(`{"level":"info","action":"start receive loops","message":"Authed websocket connected"}` + "\n")

	allocs = testing.AllocsPerRun(200, func() {
		_, _ = w.WriteLevel(zerolog.InfoLevel, wsInfo)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op for demoted WS info event at INFO level, got %.2f", allocs)
	}
}

func TestLogrusWriterConcurrentLevelAndClosingAccess(t *testing.T) {
	t.Parallel()

	c := New(Credentials{})
	c.rootLogger.SetOutput(io.Discard)
	c.rootAPILogger.SetOutput(io.Discard)
	c.SetLogLevel("debug")
	c.SetLogAPICalls("debug")

	zlog := newSessionZerologger(c.logger, c.apiLogger, &c.closing).
		With().Str(jsonFieldAction, startReceiveLoopsScope).Logger()

	var (
		wg   sync.WaitGroup
		done atomic.Bool
	)

	wg.Add(3)

	go func() {
		defer wg.Done()

		levels := []string{"error", "warn", "info", "debug", "trace"}
		for i := range 200 {
			c.SetLogLevel(levels[i%len(levels)])
			c.SetLogAPICalls(levels[(i+2)%len(levels)])
		}

		done.Store(true)
	}()

	go func() {
		defer wg.Done()

		for !done.Load() {
			c.closing.Store(true)
			c.closing.Store(false)
		}
	}()

	go func() {
		defer wg.Done()

		sentClose := errors.New("error in readLoop: sent close frame: use of closed network connection")
		for !done.Load() {
			zlog.Err(sentClose).Msg(authedWSDisconnected)
			zlog.Err(web.ErrForcedReconnect).Msg(unauthedWSDisconnected)
			zlog.Info().Msg("Authed websocket connected")
			zlog.Debug().Uint64("response_id", 1).Msg("Received WS response")
		}
	}()

	wg.Wait()
}
