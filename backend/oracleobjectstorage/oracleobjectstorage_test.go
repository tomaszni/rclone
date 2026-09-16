//go:build !plan9 && !solaris && !js

package oracleobjectstorage

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ncw/swift/v2"
	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/fstest/fstests"
	"github.com/rclone/rclone/lib/random"
	"github.com/rclone/rclone/lib/readers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIntegration runs integration tests against the remote
func TestIntegration(t *testing.T) {
	fstests.Run(t, &fstests.Opt{
		RemoteName:  "TestOracleObjectStorage:",
		TiersToTest: []string{"standard", "archive"},
		NilObject:   (*Object)(nil),
		ChunkedUpload: fstests.ChunkedUploadConfig{
			MinChunkSize: minChunkSize,
		},
	})
}

func TestIsZeroLength(t *testing.T) {
	newFile := func(contents string) *os.File {
		file, err := os.CreateTemp(t.TempDir(), "stream")
		require.NoError(t, err)
		_, err = file.WriteString(contents)
		require.NoError(t, err)
		_, err = file.Seek(0, io.SeekStart)
		require.NoError(t, err)
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	closedFile := newFile("")
	require.NoError(t, closedFile.Close())

	for _, test := range []struct {
		name         string
		in           io.Reader
		want         bool
		wantContents string
	}{
		{name: "EmptyBuffer", in: bytes.NewBuffer(nil), want: true},
		{name: "NonEmptyBuffer", in: bytes.NewBufferString("contents"), want: false},
		{name: "EmptyBytesReader", in: bytes.NewReader(nil), want: true},
		{name: "NonEmptyBytesReader", in: bytes.NewReader([]byte("contents")), want: false},
		{name: "EmptyStringsReader", in: strings.NewReader(""), want: true},
		{name: "NonEmptyStringsReader", in: strings.NewReader("contents"), want: false},
		{name: "EmptyBufferedStream", in: bufio.NewReader(io.TeeReader(bytes.NewReader(nil), io.Discard)), want: true},
		{name: "NonEmptyBufferedStream", in: bufio.NewReader(io.TeeReader(bytes.NewBufferString("contents"), io.Discard)), want: false, wantContents: "contents"},
		{name: "BufferedStreamError", in: bufio.NewReader(readers.ErrorReader{Err: errors.New("stream error")}), want: false},
		{name: "EmptyFile", in: newFile(""), want: true},
		{name: "NonEmptyFile", in: newFile("contents"), want: false},
		{name: "ClosedFile", in: closedFile, want: false},
		{name: "OpaqueEmptyStream", in: io.TeeReader(bytes.NewReader(nil), io.Discard), want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, isZeroLength(test.in))
			if test.wantContents != "" {
				contents, err := io.ReadAll(test.in)
				require.NoError(t, err)
				assert.Equal(t, test.wantContents, string(contents))
			}
		})
	}
}

func gz(t *testing.T, s string) string {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err := zw.Write([]byte(s))
	require.NoError(t, err)
	err = zw.Close()
	require.NoError(t, err)
	return buf.String()
}

func md5sum(t *testing.T, s string) string {
	hash := md5.Sum([]byte(s))
	return fmt.Sprintf("%x", hash)
}

func TestMetadata(t *testing.T) {
	stringPtr := func(s string) *string { return &s }
	lastModified := common.SDKTime{Time: fstest.Time("2001-02-03T04:05:06Z")}
	mtime, err := swift.FloatStringToTime("987654321.0")
	require.NoError(t, err)
	o := &Object{fs: &Fs{}}
	err = o.decodeMetaDataHead(&objectstorage.HeadObjectResponse{
		CacheControl:       stringPtr("max-age=60"),
		ContentDisposition: stringPtr("attachment"),
		ContentEncoding:    stringPtr("gzip"),
		ContentLanguage:    stringPtr("en"),
		ContentType:        stringPtr("text/plain"),
		LastModified:       &lastModified,
		OpcMeta: map[string]string{
			"potato":    "jersey",
			metaMtime:   "987654321.0",
			metaMD5Hash: "ignored",
		},
	})
	require.NoError(t, err)

	metadata, err := o.Metadata(context.Background())
	require.NoError(t, err)
	assert.Equal(t, fs.Metadata{
		"cache-control":       "max-age=60",
		"content-disposition": "attachment",
		"content-encoding":    "gzip",
		"content-language":    "en",
		"content-type":        "text/plain",
		"potato":              "jersey",
		"mtime":               mtime.Format(time.RFC3339Nano),
		"btime":               lastModified.Time.Format(time.RFC3339Nano),
	}, metadata)
}

func TestCopyMetadata(t *testing.T) {
	ctx, ci := fs.AddConfig(context.Background())
	ci.Metadata = true
	src := &Object{
		fs: &Fs{ci: ci},
		meta: map[string]string{
			metaMtime: "987654321.0",
			"potato":  "jersey",
		},
	}
	f := &Fs{}

	metadata, changed, err := f.copyMetadata(ctx, src)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, "987654321", metadata[metaMtime])

	ci.MetadataSet = fs.Metadata{"potato": "royal"}
	metadata, changed, err = f.copyMetadata(ctx, src)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, "royal", metadata["potato"])
}

// InternalTestGzipEncoding tests that a file uploaded with
// Content-Encoding: gzip can be downloaded with and without
// decompression.
func (f *Fs) InternalTestGzipEncoding(t *testing.T) {
	ctx := context.Background()
	original := random.String(1000)
	contents := gz(t, original)
	item := fstest.NewItem("test-gzip-encoding", contents, fstest.Time("2001-05-06T04:05:06.499999999Z"))
	obj := fstests.PutTestContentsMetadata(ctx, t, f, &item, true, contents, true, "text/plain", nil, &fs.HTTPOption{Key: "Content-Encoding", Value: "gzip"})
	defer func() {
		assert.NoError(t, obj.Remove(ctx))
	}()
	o := obj.(*Object)

	checkDownload := func(wantContents string, wantSize int64, wantHash string) {
		gotContents := fstests.ReadObject(ctx, t, o, -1)
		assert.Equal(t, wantContents, gotContents)
		assert.Equal(t, wantSize, o.Size())
		gotHash, err := o.Hash(ctx, hash.MD5)
		require.NoError(t, err)
		assert.Equal(t, wantHash, gotHash)
	}

	t.Run("NoDecompress", func(t *testing.T) {
		checkDownload(contents, int64(len(contents)), md5sum(t, contents))
	})
	t.Run("Decompress", func(t *testing.T) {
		f.opt.Decompress = true
		defer func() {
			f.opt.Decompress = false
		}()
		checkDownload(original, -1, "")
	})
}

// InternalTestPurgeBatches tests purging more objects than fit in one batch.
func (f *Fs) InternalTestPurgeBatches(t *testing.T) {
	ctx := context.Background()
	const (
		dir               = "purge-batches"
		objectCount       = 1001
		uploadConcurrency = 16
	)
	defer func() { _ = f.Purge(ctx, dir) }()
	jobs := make(chan int)
	errs := make(chan error, objectCount)
	var wg sync.WaitGroup
	for range uploadConcurrency {
		wg.Go(func() {
			for i := range jobs {
				remote := fmt.Sprintf("%s/%04d", dir, i)
				src := object.NewStaticObjectInfo(remote, time.Time{}, 0, true, nil, f)
				_, err := f.Put(ctx, bytes.NewReader(nil), src)
				if err != nil {
					errs <- err
				}
			}
		})
	}
	for i := range objectCount {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, f.Purge(ctx, dir))
	entries, err := f.List(ctx, dir)
	require.NoError(t, err)
	assert.Empty(t, entries)
}

// InternalTestPurgeDirectoryMarkers tests purging directory marker objects.
func (f *Fs) InternalTestPurgeDirectoryMarkers(t *testing.T) {
	ctx := context.Background()
	const dir = "purge-directory-markers"
	bucketName, directory := f.split(dir)
	objectNames := []string{
		directory + "/",
		directory + "/child/",
		directory + "/child/object",
	}
	defer func() { _ = f.Purge(ctx, dir) }()
	for _, objectName := range objectNames {
		req := objectstorage.PutObjectRequest{
			NamespaceName: new(f.opt.Namespace),
			BucketName:    new(bucketName),
			ObjectName:    new(objectName),
			PutObjectBody: io.NopCloser(bytes.NewReader(nil)),
		}
		err := f.pacer.Call(func() (bool, error) {
			resp, err := f.srv.PutObject(ctx, req)
			return shouldRetry(ctx, resp.HTTPResponse(), err)
		})
		require.NoError(t, err)
	}
	// Use the SDK directly because normal OOS listings hide directory markers.
	listObjectNames := func() []string {
		req := objectstorage.ListObjectsRequest{
			NamespaceName: new(f.opt.Namespace),
			BucketName:    new(bucketName),
			Prefix:        new(directory + "/"),
		}
		var resp objectstorage.ListObjectsResponse
		err := f.pacer.Call(func() (bool, error) {
			var err error
			resp, err = f.srv.ListObjects(ctx, req)
			return shouldRetry(ctx, resp.HTTPResponse(), err)
		})
		require.NoError(t, err)
		names := make([]string, 0, len(resp.Objects))
		for _, object := range resp.Objects {
			names = append(names, *object.Name)
		}
		return names
	}
	assert.ElementsMatch(t, objectNames, listObjectNames())
	require.NoError(t, f.Purge(ctx, dir))
	assert.Empty(t, listObjectNames())
}

// InternalTest is called by fstests.Run to extra tests
func (f *Fs) InternalTest(t *testing.T) {
	t.Run("GzipEncoding", f.InternalTestGzipEncoding)
	t.Run("PurgeBatches", f.InternalTestPurgeBatches)
	t.Run("PurgeDirectoryMarkers", f.InternalTestPurgeDirectoryMarkers)
}

func (f *Fs) SetUploadChunkSize(cs fs.SizeSuffix) (fs.SizeSuffix, error) {
	return f.setUploadChunkSize(cs)
}

func (f *Fs) SetUploadCutoff(cs fs.SizeSuffix) (fs.SizeSuffix, error) {
	return f.setUploadCutoff(cs)
}

func (f *Fs) SetCopyCutoff(cs fs.SizeSuffix) (fs.SizeSuffix, error) {
	return f.setCopyCutoff(cs)
}

var (
	_ fstests.SetUploadChunkSizer = (*Fs)(nil)
	_ fstests.SetUploadCutoffer   = (*Fs)(nil)
	_ fstests.SetCopyCutoffer     = (*Fs)(nil)
)
