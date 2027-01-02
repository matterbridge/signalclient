//go:build signal

package signalclient

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
)

func TestSetRedactMessageLogsParsing(t *testing.T) {
	var nilClient *Client
	nilClient.SetRedactMessageLogs("all")

	var buf bytes.Buffer

	c := New(Credentials{})
	c.rootLogger.SetOutput(&buf)
	c.rootLogger.SetLevel(logrus.WarnLevel)

	cases := []struct {
		in      string
		want    int32
		wantWrn bool
	}{
		{"", redactLevelOff, false},
		{"off", redactLevelOff, false},
		{"false", redactLevelOff, false},
		{"content", redactLevelContent, false},
		{"true", redactLevelContent, false},
		{"users", redactLevelUsers, false},
		{"all", redactLevelAll, false},
		{"invalid", redactLevelAll, true},
	}

	for _, tc := range cases {
		buf.Reset()
		c.SetRedactMessageLogs(tc.in)

		if got := c.redactLevel(); got != tc.want {
			t.Fatalf("SetRedactMessageLogs(%q) = %d, want %d", tc.in, got, tc.want)
		}

		hasWarn := strings.Contains(buf.String(), "Failed to parse specified redact-message-logs level")
		if hasWarn != tc.wantWrn {
			t.Fatalf("SetRedactMessageLogs(%q): warn=%v, want %v", tc.in, hasWarn, tc.wantWrn)
		}
	}
}

func TestSignalmeowWriterRedactsOnlyAtAll(t *testing.T) {
	var apiBuf bytes.Buffer

	c := New(Credentials{})
	c.rootAPILogger.SetOutput(&apiBuf)
	c.SetLogAPICalls("trace")

	zlog := newSessionZerologger(c.logger, c.apiLogger, &c.closing, &c.redactLogs)

	for _, lvl := range []string{"off", "content", "users"} {
		apiBuf.Reset()
		c.SetRedactMessageLogs(lvl)
		zlog.Trace().Str("raw_data", "confidential-signal-body").Msg("Raw event data")

		if !strings.Contains(apiBuf.String(), "confidential-signal-body") {
			t.Fatalf("level %q should keep signalmeow SDK trace output: %q", lvl, apiBuf.String())
		}
	}

	apiBuf.Reset()
	c.SetRedactMessageLogs("all")
	zlog.Trace().Str("raw_data", "confidential-signal-body").Msg("Raw event data")

	out := apiBuf.String()
	if strings.Contains(out, "confidential-signal-body") || !strings.Contains(out, "[signalmeow] [redacted,") {
		t.Fatalf("level all should redact signalmeow SDK line: %q", out)
	}
}

func TestFormatFailedRecipientsRedactionLevels(t *testing.T) {
	aci := uuid.New()
	c := New(Credentials{})
	c.CacheUser(&User{
		ACI:         aci.String(),
		ContactName: "Alice Realname",
		ProfileName: "Alice Profile",
		Username:    "alice.01",
		PhoneNumber: "+15551234567",
	})

	failures := []signalmeow.FailedSendResult{{
		Recipient: libsignalgo.NewACIServiceID(aci),
		Error:     errors.New("delivery-error-detail"),
	}}

	// "off": contact name and error shown.
	c.SetRedactMessageLogs("off")

	out := c.formatFailedRecipients(failures)
	if !strings.Contains(out, "Alice Realname") || !strings.Contains(out, "delivery-error-detail") {
		t.Fatalf("off level should keep contact name and error: %q", out)
	}

	// "content": contact/profile/phone and error redacted; non-PII username kept.
	c.SetRedactMessageLogs("content")

	out = c.formatFailedRecipients(failures)
	if strings.Contains(out, "Alice Realname") || strings.Contains(out, "+15551234567") || strings.Contains(out, "delivery-error-detail") {
		t.Fatalf("content level leaked PII or error: %q", out)
	}

	if !strings.Contains(out, "alice.01") {
		t.Fatalf("content level should retain Signal username: %q", out)
	}

	// "users": username redacted too; opaque ACI preserved.
	c.SetRedactMessageLogs("users")

	out = c.formatFailedRecipients(failures)
	if strings.Contains(out, "alice.01") || strings.Contains(out, "Alice Realname") || strings.Contains(out, "delivery-error-detail") {
		t.Fatalf("users level leaked username/PII/error: %q", out)
	}

	if !strings.Contains(out, aci.String()) {
		t.Fatalf("users level should preserve opaque ACI: %q", out)
	}
}

func TestLogAPICallRedactsErrorAtContent(t *testing.T) {
	var apiBuf bytes.Buffer

	c := New(Credentials{})
	c.rootAPILogger.SetOutput(&apiBuf)
	c.SetRedactMessageLogs("content")

	c.logAPICallOnly("RetrieveProfile", 0, time.Now(), errors.New("https://cdn.signal.org/secret-path"))

	out := apiBuf.String()
	if strings.Contains(out, "secret-path") || !strings.Contains(out, "RetrieveProfile #0 failed") || !strings.Contains(out, "[redacted,") {
		t.Fatalf("expected redacted API error log, got %q", out)
	}
}
