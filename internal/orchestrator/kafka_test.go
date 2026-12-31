package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/luis/file-processor/internal/pool"
	"github.com/luis/file-processor/internal/port"
	"github.com/luis/file-processor/internal/processor"
)

type mockStorage struct {
	downloadFunc func(ctx context.Context, bucket, key string) ([]byte, error)
	uploadFunc   func(ctx context.Context, bucket, key string, data []byte, contentType string) error
	deleteFunc   func(ctx context.Context, bucket, key string) error
	releaseFunc  func(data []byte)
}

func (m *mockStorage) Download(ctx context.Context, bucket, key string) ([]byte, error) {
	if m.downloadFunc != nil {
		return m.downloadFunc(ctx, bucket, key)
	}
	return nil, nil
}

func (m *mockStorage) Upload(ctx context.Context, bucket, key string, data []byte, contentType string) error {
	if m.uploadFunc != nil {
		return m.uploadFunc(ctx, bucket, key, data, contentType)
	}
	return nil
}

func (m *mockStorage) Delete(ctx context.Context, bucket, key string) error {
	if m.deleteFunc != nil {
		return m.deleteFunc(ctx, bucket, key)
	}
	return nil
}

func (m *mockStorage) Release(data []byte) {
	if m.releaseFunc != nil {
		m.releaseFunc(data)
	}
}

type mockProducer struct {
	emitFunc    func(ctx context.Context, rawPath, originalUrl, targetBucket string, results []port.ProcessingResult) error
	emitDocFunc func(ctx context.Context, rawPath, targetBucket, targetPath string, metadata *port.DocumentMetadata) error
}

func (m *mockProducer) EmitProcessingCompletedEvent(ctx context.Context, rawPath, originalUrl, targetBucket string, results []port.ProcessingResult) error {
	if m.emitFunc != nil {
		return m.emitFunc(ctx, rawPath, originalUrl, targetBucket, results)
	}
	return nil
}

func (m *mockProducer) EmitDocumentProcessingCompletedEvent(ctx context.Context, rawPath, targetBucket, targetPath string, metadata *port.DocumentMetadata) error {
	if m.emitDocFunc != nil {
		return m.emitDocFunc(ctx, rawPath, targetBucket, targetPath, metadata)
	}
	return nil
}

func TestKafkaOrchestrator_Handle(t *testing.T) {
	testPool := pool.NewWorkerPool(1, processor.DefaultConfig)
	testPool.SetProcessFunc(func(data []byte, cfg processor.ImageConfig, isBackfill bool, widths []int) ([]processor.ProcessedResult, error) {
		return []processor.ProcessedResult{{Data: []byte("sanitized"), Metadata: &processor.Metadata{}, Kind: processor.KindOriginal}}, nil
	})

	ms := &mockStorage{
		downloadFunc: func(ctx context.Context, bucket, key string) ([]byte, error) {
			if bucket != "processing" || key != "ab/test.jpg" {
				return nil, errors.New("unexpected download arguments")
			}
			return []byte("original"), nil
		},
		uploadFunc: func(ctx context.Context, bucket, key string, data []byte, contentType string) error {
			if bucket != "books" || key != "ab/test.webp" {
				return errors.New("unexpected upload arguments")
			}
			if string(data) != "sanitized" {
				return errors.New("unexpected data uploaded")
			}
			return nil
		},
	}
	mp := &mockProducer{
		emitFunc: func(ctx context.Context, rawPath, originalUrl, targetBucket string, results []port.ProcessingResult) error {
			if rawPath != "ab/test.jpg" || originalUrl != "https://example.com/test.jpg" || targetBucket != "books" || len(results) != 1 || results[0].TargetPath != "ab/test.webp" {
				return errors.New("unexpected event emitted")
			}
			return nil
		},
	}

	o := NewKafkaOrchestrator(ms, mp, testPool)
	err := o.Handle(context.Background(), port.ImageProcessingRequest{
		RawBucket:    "processing",
		RawPath:      "ab/test.jpg",
		OriginalUrl:  "https://example.com/test.jpg",
		TargetBucket: "books",
		TargetPath:   "ab/test.webp",
	})
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

// TestKafkaOrchestrator_Handle_Variants covers the opt-in multi-resolution
// variants feature end to end through the orchestrator: each result's Kind
// must map to its own S3 key suffix (original path untouched, "_wWIDTH" for
// variants), and Kind must be propagated into the completed event so
// downstream consumers can tell a variant from the primary output.
func TestKafkaOrchestrator_Handle_Variants(t *testing.T) {
	testPool := pool.NewWorkerPool(1, processor.DefaultConfig)
	testPool.SetProcessFunc(func(data []byte, cfg processor.ImageConfig, isBackfill bool, widths []int) ([]processor.ProcessedResult, error) {
		return []processor.ProcessedResult{
			{Data: []byte("original"), Metadata: &processor.Metadata{Width: 1200, MimeType: "image/webp"}, Kind: processor.KindOriginal},
			{Data: []byte("v600"), Metadata: &processor.Metadata{Width: 600, MimeType: "image/webp"}, Kind: processor.KindVariant},
			{Data: []byte("v300"), Metadata: &processor.Metadata{Width: 300, MimeType: "image/webp"}, Kind: processor.KindVariant},
		}, nil
	})

	var mu sync.Mutex
	uploaded := map[string][]byte{}
	ms := &mockStorage{
		downloadFunc: func(ctx context.Context, bucket, key string) ([]byte, error) {
			return []byte("raw"), nil
		},
		uploadFunc: func(ctx context.Context, bucket, key string, data []byte, contentType string) error {
			mu.Lock()
			defer mu.Unlock()
			uploaded[key] = data
			return nil
		},
		deleteFunc: func(ctx context.Context, bucket, key string) error {
			return nil
		},
	}

	var emitted []port.ProcessingResult
	mp := &mockProducer{
		emitFunc: func(ctx context.Context, rawPath, originalUrl, targetBucket string, results []port.ProcessingResult) error {
			emitted = results
			return nil
		},
	}

	o := NewKafkaOrchestrator(ms, mp, testPool)
	err := o.Handle(context.Background(), port.ImageProcessingRequest{
		RawBucket:    "processing",
		RawPath:      "ab/test.jpg",
		TargetBucket: "books",
		TargetPath:   "ab/test.webp",
		Widths:       []int{600, 300},
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	wantUploads := map[string]string{
		"ab/test.webp":      "original",
		"ab/test_w600.webp": "v600",
		"ab/test_w300.webp": "v300",
	}
	if len(uploaded) != len(wantUploads) {
		t.Fatalf("expected %d uploaded objects, got %d: %v", len(wantUploads), len(uploaded), uploaded)
	}
	for key, wantData := range wantUploads {
		got, ok := uploaded[key]
		if !ok {
			t.Errorf("expected key %q to be uploaded, it was not (got keys: %v)", key, uploaded)
			continue
		}
		if string(got) != wantData {
			t.Errorf("key %q: expected data %q, got %q", key, wantData, got)
		}
	}

	if len(emitted) != 3 {
		t.Fatalf("expected 3 results in the completed event, got %d", len(emitted))
	}
	wantKinds := map[string]string{
		"ab/test.webp":      processor.KindOriginal,
		"ab/test_w600.webp": processor.KindVariant,
		"ab/test_w300.webp": processor.KindVariant,
	}
	for _, r := range emitted {
		if wantKinds[r.TargetPath] != r.Kind {
			t.Errorf("result %q: expected Kind=%q, got %q", r.TargetPath, wantKinds[r.TargetPath], r.Kind)
		}
	}
}

// An image can be redelivered until its offset is committed, which happens after
// Handle returns, so Handle must leave the original alone. Documents are deleted
// by Handle, but only once the completed event has been published.
func TestHandle_KeepsOriginalWhileItMayBeNeeded(t *testing.T) {
	testPool := pool.NewWorkerPool(1, processor.DefaultConfig)
	defer testPool.Shutdown()
	testPool.SetProcessFunc(func(data []byte, cfg processor.ImageConfig, isBackfill bool, widths []int) ([]processor.ProcessedResult, error) {
		return []processor.ProcessedResult{{Data: []byte("x"), Metadata: &processor.Metadata{}, Kind: processor.KindOriginal}}, nil
	})

	handlers := map[string]func(ms *mockStorage, mp *mockProducer) error{
		"image": func(ms *mockStorage, mp *mockProducer) error {
			return NewKafkaOrchestrator(ms, mp, testPool).Handle(context.Background(), port.ImageProcessingRequest{
				RawBucket: "processing", RawPath: "a.jpg", TargetBucket: "books", TargetPath: "a.webp",
			})
		},
		"document": func(ms *mockStorage, mp *mockProducer) error {
			return NewDocumentOrchestrator(ms, mp).Handle(context.Background(), "processing", "a.pdf", "books", "a.pdf", "PDF")
		},
	}

	for name, handle := range handlers {
		for _, emitErr := range []error{nil, errors.New("broker unavailable")} {
			t.Run(fmt.Sprintf("%s/emitErr=%v", name, emitErr), func(t *testing.T) {
				var calls []string
				emit := func() error {
					calls = append(calls, "emit")
					return emitErr
				}
				ms := &mockStorage{deleteFunc: func(context.Context, string, string) error {
					calls = append(calls, "delete")
					return nil
				}}
				mp := &mockProducer{
					emitFunc: func(context.Context, string, string, string, []port.ProcessingResult) error { return emit() },
					emitDocFunc: func(context.Context, string, string, string, *port.DocumentMetadata) error {
						return emit()
					},
				}

				err := handle(ms, mp)

				want := []string{"emit"}
				if name == "document" && emitErr == nil {
					want = []string{"emit", "delete"}
				}
				if !errors.Is(err, emitErr) {
					t.Errorf("Handle error = %v, want %v", err, emitErr)
				}
				if !slices.Equal(calls, want) {
					t.Errorf("calls = %v, want %v", calls, want)
				}
			})
		}
	}
}

func TestDeleteOriginal(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  port.ImageProcessingRequest
		want []string
	}{
		{"raw image", port.ImageProcessingRequest{RawPath: "processing/ab/a.jpg"}, []string{"processing/ab/a.jpg"}},
		{"explicit bucket", port.ImageProcessingRequest{RawBucket: "processing", RawPath: "ab/a.jpg"}, []string{"processing/ab/a.jpg"}},
		{"backfill source is the final image", port.ImageProcessingRequest{RawPath: "books/ab/a.webp", IsBackfill: true}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var deleted []string
			ms := &mockStorage{deleteFunc: func(_ context.Context, bucket, key string) error {
				deleted = append(deleted, bucket+"/"+key)
				return errors.New("a failed delete is only a warning")
			}}
			NewKafkaOrchestrator(ms, &mockProducer{}, nil).DeleteOriginal(context.Background(), tc.req)
			if !slices.Equal(deleted, tc.want) {
				t.Errorf("deleted %v, want %v", deleted, tc.want)
			}
		})
	}
}

// Releasing the original while a timed-out worker still reads it would let a
// retry download another copy on top of it, past the storage memory limit.
func TestHandle_ReleasesOriginalOnlyAfterWorkerIsDone(t *testing.T) {
	testPool := pool.NewWorkerPool(1, processor.DefaultConfig)
	defer testPool.Shutdown()
	started := make(chan struct{})
	finish := make(chan struct{})
	testPool.SetProcessFunc(func([]byte, processor.ImageConfig, bool, []int) ([]processor.ProcessedResult, error) {
		close(started)
		<-finish
		return nil, nil
	})

	released := make(chan struct{}, 2)
	storage := &mockStorage{releaseFunc: func([]byte) { released <- struct{}{} }}
	orch := NewKafkaOrchestrator(storage, &mockProducer{}, testPool)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-started
		cancel()
	}()
	if err := orch.Handle(ctx, port.ImageProcessingRequest{RawPath: "a/b.png"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	select {
	case <-released:
		t.Error("original released while the worker was still using it")
	case <-time.After(50 * time.Millisecond):
	}

	close(finish)
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("original was never released")
	}
}
