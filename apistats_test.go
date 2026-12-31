//go:build signal

package signalclient

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
)

func TestClientAPIStatsNilAndZero(t *testing.T) {
	var nilClient *Client
	if got := nilClient.APIStats(); got != (APIStats{}) {
		t.Fatalf("nil Client.APIStats() = %+v, want zero", got)
	}

	c := &Client{}
	if got := c.APIStats(); got != (APIStats{}) {
		t.Fatalf("zero Client.APIStats() = %+v, want zero", got)
	}
}

func TestIsRateLimitError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"generic", errors.New("boom"), false},
		{"err_rate_limited", signalmeow.ErrRateLimited, true},
		{"rate_limit_error", signalmeow.RateLimitError, true},
		{"contact_discovery", signalmeow.ContactDiscoveryRateLimitError{RetryAfter: time.Second}, true},
		{"http_429", web.HTTPStatusError{StatusCode: http.StatusTooManyRequests, Status: "429 Too Many Requests"}, true},
		{"http_500", web.HTTPStatusError{StatusCode: http.StatusInternalServerError, Status: "500 Internal Server Error"}, false},
		{"status_429_text", errors.New("unexpected response status: 429"), true},
	}

	for _, tc := range cases {
		if got := isRateLimitError(tc.err); got != tc.want {
			t.Fatalf("isRateLimitError(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestLogAndRetryAPICallRecordStats(t *testing.T) {
	// Zero-value Client (apiLogger == nil) must still record stats.
	c := &Client{}

	start := time.Now().Add(-3 * time.Millisecond)
	c.logAPICall("WsPing", start, nil)
	c.logAPICall("HttpPing", start, web.HTTPStatusError{StatusCode: http.StatusTooManyRequests})
	c.logAPICall("RetrieveProfile", start, errors.New("timeout"))

	got := c.APIStats()
	if got.Calls != 3 || got.Errors != 2 || got.RateLimits != 1 || got.TotalMs < 6 {
		t.Fatalf("unexpected APIStats after logAPICall: %+v", got)
	}

	// retryAPICall counts each attempt, records intermediate rate limits, and
	// excludes backoff sleep from TotalMs.
	beforeRetry := c.APIStats()

	var attempts atomic.Int32

	err := c.retryAPICall(t.Context(), "SendMessage", func() error {
		time.Sleep(2 * time.Millisecond)

		if attempts.Add(1) == 1 {
			return signalmeow.ContactDiscoveryRateLimitError{RetryAfter: 100 * time.Millisecond}
		}

		return nil
	})
	if err != nil {
		t.Fatalf("retryAPICall unexpected error: %v", err)
	}

	got = c.APIStats()
	if got.Calls != 5 || got.Errors != 3 || got.RateLimits != 2 {
		t.Fatalf("unexpected APIStats after retryAPICall: %+v", got)
	}

	if retryDeltaMs := got.TotalMs - beforeRetry.TotalMs; retryDeltaMs >= 80 {
		t.Fatalf("expected retry backoff sleep to be excluded from TotalMs, got delta %dms", retryDeltaMs)
	}

	// Canceling context during backoff sleep must not double-count a second attempt.
	cancelCtx, cancel := context.WithCancel(t.Context())

	err = c.retryAPICall(cancelCtx, "SendMessage", func() error {
		go func() {
			time.Sleep(10 * time.Millisecond)
			cancel()
		}()

		return signalmeow.ContactDiscoveryRateLimitError{RetryAfter: 5 * time.Second}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	got = c.APIStats()
	if got.Calls != 6 || got.Errors != 4 || got.RateLimits != 3 {
		t.Fatalf("unexpected APIStats after canceled retry: %+v", got)
	}
}

func TestDownloadAttachmentRecordsAPIStatsOnlyWhenInvoked(t *testing.T) {
	c := New(Credentials{})

	// Non-downloadable attachment returns before network I/O and must not count.
	_, err := c.DownloadAttachmentMaxBytes(t.Context(), Attachment{}, 1024)
	if !errors.Is(err, ErrAttachmentNotDownloadable) {
		t.Fatalf("expected ErrAttachmentNotDownloadable, got %v", err)
	}

	if got := c.APIStats(); got.Calls != 0 {
		t.Fatalf("expected 0 calls on early rejection, got %+v", got)
	}

	c.downloadAttachmentFunc = func(_ context.Context, _ *signalpb.AttachmentPointer) ([]byte, error) {
		time.Sleep(2 * time.Millisecond)

		return []byte("ok"), nil
	}

	att := Attachment{
		Size: 2,
		ref: attachmentRef{ptr: &signalpb.AttachmentPointer{
			AttachmentIdentifier: &signalpb.AttachmentPointer_CdnKey{CdnKey: "cdn-key"},
			Key:                  make([]byte, signalAttachmentKeyLen),
		}},
	}

	data, err := c.DownloadAttachmentMaxBytes(t.Context(), att, 1024)
	if err != nil || string(data) != "ok" {
		t.Fatalf("DownloadAttachmentMaxBytes = (%q, %v), want (\"ok\", nil)", data, err)
	}

	got := c.APIStats()
	if got.Calls != 1 || got.Errors != 0 || got.TotalMs < 1 {
		t.Fatalf("unexpected APIStats after download: %+v", got)
	}
}

func TestClientAPIStatsConcurrent(t *testing.T) {
	c := New(Credentials{})

	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			for range 25 {
				c.recordAPICall(time.Millisecond, nil)
				_ = c.APIStats()
			}
		})
	}

	wg.Wait()

	got := c.APIStats()
	if got.Calls != 100 || got.Errors != 0 || got.RateLimits != 0 || got.TotalMs != 100 {
		t.Fatalf("unexpected concurrent APIStats: %+v", got)
	}
}
