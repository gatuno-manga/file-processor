package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

type mockMinioClient struct {
	statObjectFunc   func(ctx context.Context, bucketName, objectName string, opts minio.StatObjectOptions) (minio.ObjectInfo, error)
	getObjectFunc    func(ctx context.Context, bucketName, objectName string, opts minio.GetObjectOptions) (io.ReadCloser, error)
	putObjectFunc    func(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64, opts minio.PutObjectOptions) (minio.UploadInfo, error)
	removeObjectFunc func(ctx context.Context, bucketName, objectName string, opts minio.RemoveObjectOptions) error
	listBucketsFunc  func(ctx context.Context) ([]minio.BucketInfo, error)
}

func (m *mockMinioClient) StatObject(ctx context.Context, bucketName, objectName string, opts minio.StatObjectOptions) (minio.ObjectInfo, error) {
	if m.statObjectFunc != nil {
		return m.statObjectFunc(ctx, bucketName, objectName, opts)
	}
	return minio.ObjectInfo{}, nil
}

func (m *mockMinioClient) GetObject(ctx context.Context, bucketName, objectName string, opts minio.GetObjectOptions) (io.ReadCloser, error) {
	if m.getObjectFunc != nil {
		return m.getObjectFunc(ctx, bucketName, objectName, opts)
	}
	return nil, nil
}

func (m *mockMinioClient) PutObject(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64, opts minio.PutObjectOptions) (minio.UploadInfo, error) {
	if m.putObjectFunc != nil {
		return m.putObjectFunc(ctx, bucketName, objectName, reader, objectSize, opts)
	}
	return minio.UploadInfo{}, nil
}

func (m *mockMinioClient) RemoveObject(ctx context.Context, bucketName, objectName string, opts minio.RemoveObjectOptions) error {
	if m.removeObjectFunc != nil {
		return m.removeObjectFunc(ctx, bucketName, objectName, opts)
	}
	return nil
}

func (m *mockMinioClient) ListBuckets(ctx context.Context) ([]minio.BucketInfo, error) {
	if m.listBucketsFunc != nil {
		return m.listBucketsFunc(ctx)
	}
	return nil, nil
}

func TestS3Adapter_Ping(t *testing.T) {
	mc := &mockMinioClient{
		listBucketsFunc: func(ctx context.Context) ([]minio.BucketInfo, error) {
			return []minio.BucketInfo{}, nil
		},
	}
	adapter := &S3Adapter{client: mc}
	if err := adapter.Ping(context.Background()); err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

// clientWithObject serves the same object for every key.
func clientWithObject(data []byte) *mockMinioClient {
	return &mockMinioClient{
		statObjectFunc: func(context.Context, string, string, minio.StatObjectOptions) (minio.ObjectInfo, error) {
			return minio.ObjectInfo{Size: int64(len(data)), ETag: "v1"}, nil
		},
		getObjectFunc: func(context.Context, string, string, minio.GetObjectOptions) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(data)), nil
		},
	}
}

func TestS3Adapter_Download(t *testing.T) {
	data := []byte("test data")
	mc := clientWithObject(data)
	mc.getObjectFunc = func(ctx context.Context, bucketName, objectName string, opts minio.GetObjectOptions) (io.ReadCloser, error) {
		if bucketName != "test-bucket" || objectName != "test-key" {
			return nil, fmt.Errorf("unexpected arguments")
		}
		if got := opts.Header().Get("If-Match"); got != `"v1"` {
			return nil, fmt.Errorf("unexpected If-Match %q", got)
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}

	result, err := newS3Adapter(mc).Download(context.Background(), "test-bucket", "test-key")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if !bytes.Equal(result, data) {
		t.Errorf("expected %s, got %s", data, result)
	}
}

// Heavy originals (e.g. PNG webtoon strips) held in memory together get the
// production container OOM-killed.
func TestS3Adapter_DownloadWaitsForMemoryBudget(t *testing.T) {
	adapter := newS3Adapter(clientWithObject(make([]byte, maxDownloadedBytes/2+1)))
	download := func() ([]byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		return adapter.Download(ctx, "b", "k")
	}

	first, err := download()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := download(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second download should wait for the first to be released, got err=%v", err)
	}
	adapter.Release(first)
	if _, err := download(); err != nil {
		t.Fatalf("download after release failed: %v", err)
	}
}

func TestS3Adapter_DownloadsFileLargerThanBudget(t *testing.T) {
	adapter := newS3Adapter(clientWithObject(make([]byte, maxDownloadedBytes+1)))
	for range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		data, err := adapter.Download(ctx, "b", "k")
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		adapter.Release(data)
	}
}

// A leaked reservation would eventually block every download.
func TestS3Adapter_FailedDownloadReturnsMemory(t *testing.T) {
	mc := clientWithObject(make([]byte, maxDownloadedBytes))
	serve := mc.getObjectFunc
	mc.getObjectFunc = func(context.Context, string, string, minio.GetObjectOptions) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("truncated"))), nil
	}
	adapter := newS3Adapter(mc)
	if _, err := adapter.Download(context.Background(), "b", "k"); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected a truncated download to fail, got %v", err)
	}

	mc.getObjectFunc = serve
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := adapter.Download(ctx, "b", "k"); err != nil {
		t.Fatalf("download after a failed one: %v", err)
	}
}

func TestS3Adapter_Upload(t *testing.T) {
	data := []byte("test data")
	contentType := "image/webp"
	mc := &mockMinioClient{
		putObjectFunc: func(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64, opts minio.PutObjectOptions) (minio.UploadInfo, error) {
			if bucketName != "test-bucket" || objectName != "test-key" {
				return minio.UploadInfo{}, fmt.Errorf("unexpected arguments")
			}
			if objectSize != int64(len(data)) {
				return minio.UploadInfo{}, fmt.Errorf("unexpected size")
			}
			if opts.ContentType != contentType {
				return minio.UploadInfo{}, fmt.Errorf("expected content type %s, got %s", contentType, opts.ContentType)
			}
			uploaded, _ := io.ReadAll(reader)
			if !bytes.Equal(uploaded, data) {
				return minio.UploadInfo{}, fmt.Errorf("unexpected data")
			}
			return minio.UploadInfo{}, nil
		},
	}

	adapter := &S3Adapter{client: mc}
	err := adapter.Upload(context.Background(), "test-bucket", "test-key", data, contentType)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestS3Adapter_Delete(t *testing.T) {
	mc := &mockMinioClient{
		removeObjectFunc: func(ctx context.Context, bucketName, objectName string, opts minio.RemoveObjectOptions) error {
			if bucketName != "test-bucket" || objectName != "test-key" {
				return fmt.Errorf("unexpected arguments")
			}
			return nil
		},
	}

	adapter := &S3Adapter{client: mc}
	err := adapter.Delete(context.Background(), "test-bucket", "test-key")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}
