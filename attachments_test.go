//go:build signal

package signalclient

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
)

func TestDataMessageAttachmentsAndDownload(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	digest := []byte("digest-bytes")
	cdnNum := uint32(2)
	size := uint32(4096)
	fileName := "report.pdf"
	contentType := "application/pdf"

	dm := &signalpb.DataMessage{
		Timestamp: new(uint64(1712345678901)),
		Attachments: []*signalpb.AttachmentPointer{
			{
				AttachmentIdentifier: &signalpb.AttachmentPointer_CdnKey{CdnKey: "cdn-key-abc"},
				CdnNumber:            &cdnNum,
				Key:                  bytes.Clone(key),
				Digest:               bytes.Clone(digest),
				Size:                 &size,
				FileName:             &fileName,
				ContentType:          &contentType,
				Thumbnail:            []byte("large-thumbnail-should-not-be-kept"),
			},
		},
	}

	post := dataMessageToChatMessage(dm, "conv-1", "sender-1", false, false)
	if len(post.Attachments) != 1 {
		t.Fatalf("expected 1 attachment, got %d", len(post.Attachments))
	}

	att := post.Attachments[0]
	if att.ID != "cdn-key-abc" || att.Filename != fileName || att.ContentType != contentType || att.Size != size {
		t.Fatalf("unexpected attachment metadata: %+v", att)
	}

	if !att.Downloadable() {
		t.Fatal("expected attachment with CDN key to be downloadable")
	}

	if len(att.ref.ptr.GetThumbnail()) != 0 {
		t.Fatal("expected thumbnail bytes to be stripped from retained attachment pointer")
	}

	c := New(Credentials{})

	// Non-downloadable attachment returns ErrAttachmentNotDownloadable.
	_, err := c.DownloadAttachment(context.Background(), Attachment{Filename: "plain.txt"})
	if !errors.Is(err, ErrAttachmentNotDownloadable) {
		t.Fatalf("expected ErrAttachmentNotDownloadable, got %v", err)
	}

	// Logged-out / not-logged-in client returns error.
	_, err = c.DownloadAttachment(context.Background(), att)
	if err == nil {
		t.Fatal("expected error when client is not logged in")
	}

	// Injected downloader receives cloned pointer fields and returns payload.
	want := []byte("decrypted-pdf-bytes")
	c.downloadAttachmentFunc = func(_ context.Context, ptr *signalpb.AttachmentPointer) ([]byte, error) {
		if ptr.GetCdnKey() != "cdn-key-abc" || ptr.GetCdnNumber() != cdnNum || !bytes.Equal(ptr.GetKey(), key) || !bytes.Equal(ptr.GetDigest(), digest) {
			t.Fatalf("unexpected pointer passed to downloader: %+v", ptr)
		}

		return want, nil
	}

	got, err := c.DownloadAttachment(context.Background(), att)
	if err != nil {
		t.Fatalf("DownloadAttachment() unexpected error: %v", err)
	}

	if !bytes.Equal(got, want) {
		t.Fatalf("DownloadAttachment() = %q, want %q", got, want)
	}

	// Closing client rejects downloads even with downloader hook.
	c.closing.Store(true)

	_, err = c.DownloadAttachment(context.Background(), att)
	if err == nil {
		t.Fatal("expected error when client is closing")
	}
}
