package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"golang.org/x/sync/semaphore"
)

// maxDownloadedBytes bounds the downloaded files held in memory at once. Pages
// are far below it; without it, a few heavy originals in flight exceed the
// production container's memory.
const maxDownloadedBytes = 32 << 20

type minioClient interface {
	StatObject(ctx context.Context, bucketName, objectName string, opts minio.StatObjectOptions) (minio.ObjectInfo, error)
	GetObject(ctx context.Context, bucketName, objectName string, opts minio.GetObjectOptions) (io.ReadCloser, error)
	PutObject(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64, opts minio.PutObjectOptions) (info minio.UploadInfo, err error)
	RemoveObject(ctx context.Context, bucketName, objectName string, opts minio.RemoveObjectOptions) error
	ListBuckets(ctx context.Context) ([]minio.BucketInfo, error)
}

type minioClientImpl struct {
	client *minio.Client
}

func (m *minioClientImpl) StatObject(ctx context.Context, bucketName, objectName string, opts minio.StatObjectOptions) (minio.ObjectInfo, error) {
	return m.client.StatObject(ctx, bucketName, objectName, opts)
}

func (m *minioClientImpl) GetObject(ctx context.Context, bucketName, objectName string, opts minio.GetObjectOptions) (io.ReadCloser, error) {
	return m.client.GetObject(ctx, bucketName, objectName, opts)
}

func (m *minioClientImpl) PutObject(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64, opts minio.PutObjectOptions) (minio.UploadInfo, error) {
	return m.client.PutObject(ctx, bucketName, objectName, reader, objectSize, opts)
}

func (m *minioClientImpl) RemoveObject(ctx context.Context, bucketName, objectName string, opts minio.RemoveObjectOptions) error {
	return m.client.RemoveObject(ctx, bucketName, objectName, opts)
}

func (m *minioClientImpl) ListBuckets(ctx context.Context) ([]minio.BucketInfo, error) {
	return m.client.ListBuckets(ctx)
}

type S3Adapter struct {
	client     minioClient
	downloaded *semaphore.Weighted
}

func newS3Adapter(client minioClient) *S3Adapter {
	return &S3Adapter{client: client, downloaded: semaphore.NewWeighted(maxDownloadedBytes)}
}

func NewS3Adapter(endpoint, accessKey, secretKey string, useSSL bool) (*S3Adapter, error) {
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(accessKey, secretKey, ""),
		Secure: useSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create minio client: %w", err)
	}

	return newS3Adapter(&minioClientImpl{client: client}), nil
}

func (a *S3Adapter) Ping(ctx context.Context) error {
	_, err := a.client.ListBuckets(ctx)
	if err != nil {
		return fmt.Errorf("s3 connectivity check failed: %w", err)
	}
	return nil
}

// downloadWeight caps a file at the whole budget, so that one larger than it is
// still downloaded, alone.
func downloadWeight(size int64) int64 {
	return min(size, maxDownloadedBytes)
}

// Download returns the whole object. It waits while other downloaded files take
// up the memory budget, so the caller must Release the data once done with it.
func (a *S3Adapter) Download(ctx context.Context, bucket, key string) ([]byte, error) {
	info, err := a.client.StatObject(ctx, bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to stat object in s3: %w", err)
	}

	weight := downloadWeight(info.Size)
	if err := a.downloaded.Acquire(ctx, weight); err != nil {
		return nil, fmt.Errorf("failed to wait for download memory: %w", err)
	}

	data, err := a.read(ctx, bucket, key, info)
	if err != nil {
		a.downloaded.Release(weight)
		return nil, err
	}
	return data, nil
}

func (a *S3Adapter) read(ctx context.Context, bucket, key string, info minio.ObjectInfo) ([]byte, error) {
	opts := minio.GetObjectOptions{}
	// The buffer has the size of this version: fail if it was replaced meanwhile.
	if err := opts.SetMatchETag(info.ETag); err != nil {
		return nil, fmt.Errorf("failed to match object version: %w", err)
	}

	object, err := a.client.GetObject(ctx, bucket, key, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to get object from s3: %w", err)
	}
	defer object.Close()

	data := make([]byte, info.Size)
	if _, err := io.ReadFull(object, data); err != nil {
		return nil, fmt.Errorf("failed to read object data: %w", err)
	}
	return data, nil
}

func (a *S3Adapter) Upload(ctx context.Context, bucket, key string, data []byte, contentType string) error {
	_, err := a.client.PutObject(ctx, bucket, key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{
		ContentType: contentType,
	})
	if err != nil {
		return fmt.Errorf("failed to upload object to s3: %w", err)
	}

	return nil
}

func (a *S3Adapter) Delete(ctx context.Context, bucket, key string) error {
	err := a.client.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{})
	if err != nil {
		return fmt.Errorf("failed to delete object from s3: %w", err)
	}

	return nil
}

// Release returns the memory reserved by Download. Call it exactly once, with the
// slice Download returned.
func (a *S3Adapter) Release(data []byte) {
	a.downloaded.Release(downloadWeight(int64(len(data))))
}
