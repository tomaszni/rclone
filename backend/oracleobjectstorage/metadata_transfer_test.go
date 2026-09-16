//go:build !plan9 && !solaris && !js

package oracleobjectstorage

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/operations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// metadataTransferHarness records the OCI operations used to transfer an object.
type metadataTransferHarness struct {
	t        *testing.T
	server   *httptest.Server
	f        *Fs
	src      fs.Object
	renames  int
	copies   int
	gets     int
	puts     int
	deletes  int
	copyMeta fs.Metadata
	putType  string
}

func newMetadataTransferHarness(t *testing.T, metadataSet fs.Metadata) (context.Context, *metadataTransferHarness) {
	t.Helper()
	h := &metadataTransferHarness{t: t}
	h.server = httptest.NewServer(http.HandlerFunc(h.serveHTTP))
	t.Cleanup(h.server.Close)

	ctx, ci := fs.AddConfig(context.Background())
	ci.Metadata = true
	ci.MetadataSet = metadataSet
	fsInfo, err := NewFs(ctx, "TestOOSMetadata", "bucket", configmap.Simple{
		"provider":      noAuth,
		"namespace":     "namespace",
		"endpoint":      h.server.URL,
		"upload_cutoff": defaultUploadCutoff.String(),
		"chunk_size":    minChunkSize.String(),
		"copy_timeout":  "1m",
	})
	require.NoError(t, err)
	h.f = fsInfo.(*Fs)
	h.src, err = h.f.NewObject(ctx, "source")
	require.NoError(t, err)
	return ctx, h
}

func (h *metadataTransferHarness) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/actions/renameObject"):
		h.renames++
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/actions/copyObject"):
		h.copies++
		var request struct {
			DestinationObjectMetadata fs.Metadata `json:"destinationObjectMetadata"`
		}
		err := json.NewDecoder(r.Body).Decode(&request)
		if err != nil {
			h.t.Errorf("failed to decode CopyObject request: %v", err)
		}
		h.copyMeta = request.DestinationObjectMetadata
		w.Header().Set("opc-work-request-id", "work-request")
		w.WriteHeader(http.StatusAccepted)
	case r.Method == http.MethodGet && r.URL.Path == "/workRequests/work-request":
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"COMPLETED"}`)
	case r.Method == http.MethodHead:
		h.writeObjectHeaders(w)
	case r.Method == http.MethodGet:
		h.gets++
		h.writeObjectHeaders(w)
		_, _ = io.WriteString(w, "contents")
	case r.Method == http.MethodPut:
		h.puts++
		h.putType = r.Header.Get("Content-Type")
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodDelete:
		h.deletes++
		w.WriteHeader(http.StatusNoContent)
	default:
		h.t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}
}

func (h *metadataTransferHarness) assertCopyMetadata(metadata fs.Metadata) {
	h.t.Helper()
	for key, value := range metadata {
		assert.Equal(h.t, value, h.copyMeta[key], "CopyObject destination metadata %q", key)
	}
}

func (h *metadataTransferHarness) writeObjectHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Length", "8")
	w.Header().Set("Content-Type", "text/plain")
	w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
	w.Header().Set("opc-meta-mtime", "987654321")
	w.Header().Set("opc-meta-potato", "jersey")
}

func (h *metadataTransferHarness) assertCalls(rename, copy, get, put, delete int) {
	h.t.Helper()
	assert.Equal(h.t, rename, h.renames, "RenameObject calls")
	assert.Equal(h.t, copy, h.copies, "CopyObject calls")
	assert.Equal(h.t, get, h.gets, "GetObject calls")
	assert.Equal(h.t, put, h.puts, "PutObject calls")
	assert.Equal(h.t, delete, h.deletes, "DeleteObject calls")
}

// TestMetadataTransferPaths verifies that metadata transfers use the fastest
// OCI operation which can apply the requested metadata.
func TestMetadataTransferPaths(t *testing.T) {
	t.Run("MoveRename", func(t *testing.T) {
		ctx, h := newMetadataTransferHarness(t, nil)
		_, err := h.f.Move(ctx, h.src, "destination")
		require.NoError(t, err)
		h.assertCalls(1, 0, 0, 0, 0)
	})

	t.Run("MoveCopyAndDelete", func(t *testing.T) {
		ctx, h := newMetadataTransferHarness(t, fs.Metadata{"potato": "royal"})
		_, err := h.f.Move(ctx, h.src, "destination")
		require.ErrorIs(t, err, fs.ErrorCantMove)
		h.assertCalls(0, 0, 0, 0, 0)

		_, err = operations.Move(ctx, h.f, nil, "destination", h.src)
		require.NoError(t, err)
		h.assertCalls(0, 1, 0, 0, 1)
		h.assertCopyMetadata(fs.Metadata{"opc-meta-potato": "royal"})
	})

	t.Run("MoveUploadAndDelete", func(t *testing.T) {
		ctx, h := newMetadataTransferHarness(t, fs.Metadata{"content-type": "application/json"})
		_, err := h.f.Move(ctx, h.src, "destination")
		require.ErrorIs(t, err, fs.ErrorCantMove)
		h.assertCalls(0, 0, 0, 0, 0)

		_, err = operations.Move(ctx, h.f, nil, "destination", h.src)
		require.NoError(t, err)
		h.assertCalls(0, 0, 1, 1, 1)
		assert.Equal(t, "application/json", h.putType)
	})

	t.Run("CopyServerSide", func(t *testing.T) {
		ctx, h := newMetadataTransferHarness(t, nil)
		_, err := h.f.Copy(ctx, h.src, "destination")
		require.NoError(t, err)
		h.assertCalls(0, 1, 0, 0, 0)
		assert.Equal(t, "jersey", h.copyMeta["opc-meta-potato"])
	})

	t.Run("CopyServerSideWithMetadata", func(t *testing.T) {
		ctx, h := newMetadataTransferHarness(t, fs.Metadata{"potato": "royal"})
		_, err := h.f.Copy(ctx, h.src, "destination")
		require.NoError(t, err)
		h.assertCalls(0, 1, 0, 0, 0)
		h.assertCopyMetadata(fs.Metadata{"opc-meta-potato": "royal"})
	})

	t.Run("CopyUpload", func(t *testing.T) {
		ctx, h := newMetadataTransferHarness(t, fs.Metadata{"content-type": "application/json"})
		_, err := h.f.Copy(ctx, h.src, "destination")
		require.ErrorIs(t, err, fs.ErrorCantCopy)
		h.assertCalls(0, 0, 0, 0, 0)

		_, err = operations.Copy(ctx, h.f, nil, "destination", h.src)
		require.NoError(t, err)
		h.assertCalls(0, 0, 1, 1, 0)
		assert.Equal(t, "application/json", h.putType)
	})
}
