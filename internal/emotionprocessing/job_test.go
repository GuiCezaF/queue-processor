package emotionprocessing_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
)

const validUserID = "4bec8c3a-61f8-402f-96db-5caf7c1e5dd8"

const validPNGBase64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="

type classifierFunc func(
	context.Context,
	string,
) (emotionprocessing.Classification, error)

func (f classifierFunc) Classify(
	ctx context.Context,
	imageBase64 string,
) (emotionprocessing.Classification, error) {
	return f(ctx, imageBase64)
}

type clockFunc func() time.Time

func (f clockFunc) Now() time.Time {
	return f()
}

type storeFunc func(context.Context, emotionprocessing.EmotionLog) error

func (f storeFunc) Save(
	ctx context.Context,
	log emotionprocessing.EmotionLog,
) error {
	return f(ctx, log)
}

func TestJobProcessPersistsValidEmotionRequest(t *testing.T) {
	capturedAt := time.Date(
		2026,
		time.July,
		29,
		15,
		30,
		0,
		0,
		time.FixedZone("America/Sao_Paulo", -3*60*60),
	)
	classification := emotionprocessing.Classification{
		Emotion:    emotionprocessing.EmotionHappy,
		Confidence: 0.91,
	}

	tests := []struct {
		name   string
		userID string
		image  string
		wantID string
	}{
		{
			name:   "canonical UUID with raw PNG Base64",
			userID: validUserID,
			image:  validPNGBase64,
			wantID: validUserID,
		},
		{
			name:   "uppercase UUID with JPEG data URL",
			userID: "4BEC8C3A-61F8-402F-96DB-5CAF7C1E5DD8",
			image:  "data:image/jpeg;base64," + validJPEGBase64(t),
			wantID: validUserID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls []string
			var persisted []emotionprocessing.EmotionLog
			var receivedImage string
			job := emotionprocessing.NewJob(
				classifierFunc(func(
					_ context.Context,
					imageBase64 string,
				) (emotionprocessing.Classification, error) {
					calls = append(calls, "classifier")
					receivedImage = imageBase64
					return classification, nil
				}),
				clockFunc(func() time.Time {
					calls = append(calls, "clock")
					return capturedAt
				}),
				storeFunc(func(
					_ context.Context,
					log emotionprocessing.EmotionLog,
				) error {
					calls = append(calls, "storage")
					persisted = append(persisted, log)
					return nil
				}),
			)

			got, err := job.Process(
				context.Background(),
				emotionprocessing.EmotionRequest{
					UserID:      tt.userID,
					ImageBase64: tt.image,
				},
			)
			if err != nil {
				t.Fatalf("Process() error = %v", err)
			}

			want := emotionprocessing.EmotionLog{
				UserID:     tt.wantID,
				Emotion:    classification.Emotion,
				Confidence: classification.Confidence,
				CapturedAt: capturedAt.UTC(),
			}
			if got != want {
				t.Fatalf("Process() = %#v, want %#v", got, want)
			}
			if len(persisted) != 1 || persisted[0] != want {
				t.Fatalf("persisted logs = %#v, want [%#v]", persisted, want)
			}
			if receivedImage != tt.image {
				t.Fatalf("classifier image = %q, want original payload", receivedImage)
			}
			assertCalls(t, calls, "classifier", "clock", "storage")
		})
	}
}

func TestJobProcessRejectsInvalidRequestWithoutCallingAdapters(t *testing.T) {
	tests := []struct {
		name    string
		request emotionprocessing.EmotionRequest
	}{
		{
			name: "empty user ID",
			request: emotionprocessing.EmotionRequest{
				ImageBase64: validPNGBase64,
			},
		},
		{
			name: "non-UUID user ID",
			request: emotionprocessing.EmotionRequest{
				UserID:      "not-a-uuid",
				ImageBase64: validPNGBase64,
			},
		},
		{
			name: "numeric user ID",
			request: emotionprocessing.EmotionRequest{
				UserID:      "123",
				ImageBase64: validPNGBase64,
			},
		},
		{
			name: "malformed UUID user ID",
			request: emotionprocessing.EmotionRequest{
				UserID:      "4bec8c3a-61f8-402f-96db-5caf7c1e5dd",
				ImageBase64: validPNGBase64,
			},
		},
		{
			name: "malformed Base64",
			request: emotionprocessing.EmotionRequest{
				UserID:      validUserID,
				ImageBase64: "%%%",
			},
		},
		{
			name: "Base64 bytes are not an image",
			request: emotionprocessing.EmotionRequest{
				UserID:      validUserID,
				ImageBase64: base64.StdEncoding.EncodeToString([]byte("not an image")),
			},
		},
		{
			name: "unsupported GIF image",
			request: emotionprocessing.EmotionRequest{
				UserID:      validUserID,
				ImageBase64: "R0lGODlhAQABAAD/ACwAAAAAAQABAAACADs=",
			},
		},
		{
			name: "data URL without Base64 marker",
			request: emotionprocessing.EmotionRequest{
				UserID:      validUserID,
				ImageBase64: "data:image/png," + validPNGBase64,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls []string
			job := recordingJob(&calls, emotionprocessing.Classification{}, nil, nil)

			got, err := job.Process(context.Background(), tt.request)

			assertFailure(t, got, err, emotionprocessing.ErrorCategoryValidation, nil)
			assertCalls(t, calls)
		})
	}
}

func TestJobProcessStopsAfterAdapterFailure(t *testing.T) {
	request := validRequest()
	classification := emotionprocessing.Classification{
		Emotion:    emotionprocessing.EmotionSad,
		Confidence: 0.73,
	}

	t.Run("classification", func(t *testing.T) {
		cause := errors.New("classifier unavailable")
		var calls []string
		job := recordingJob(&calls, classification, cause, nil)

		got, err := job.Process(context.Background(), request)

		assertFailure(
			t,
			got,
			err,
			emotionprocessing.ErrorCategoryClassification,
			cause,
		)
		assertCalls(t, calls, "classifier")
	})

	t.Run("persistence", func(t *testing.T) {
		cause := errors.New("storage unavailable")
		var calls []string
		job := recordingJob(&calls, classification, nil, cause)

		got, err := job.Process(context.Background(), request)

		assertFailure(
			t,
			got,
			err,
			emotionprocessing.ErrorCategoryPersistence,
			cause,
		)
		assertCalls(t, calls, "classifier", "clock", "storage")
	})
}

func TestJobProcessHandlesCancellation(t *testing.T) {
	t.Run("already canceled takes precedence over validation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var calls []string
		job := recordingJob(&calls, emotionprocessing.Classification{}, nil, nil)

		got, err := job.Process(ctx, emotionprocessing.EmotionRequest{})

		assertFailure(
			t,
			got,
			err,
			emotionprocessing.ErrorCategoryCancellation,
			context.Canceled,
		)
		assertCalls(t, calls)
	})

	t.Run("expired deadline", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(
			context.Background(),
			time.Now().Add(-time.Second),
		)
		defer cancel()
		var calls []string
		job := recordingJob(&calls, emotionprocessing.Classification{}, nil, nil)

		got, err := job.Process(ctx, validRequest())

		assertFailure(
			t,
			got,
			err,
			emotionprocessing.ErrorCategoryCancellation,
			context.DeadlineExceeded,
		)
		assertCalls(t, calls)
	})

	t.Run("during classification", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var calls []string
		job := emotionprocessing.NewJob(
			classifierFunc(func(
				ctx context.Context,
				_ string,
			) (emotionprocessing.Classification, error) {
				calls = append(calls, "classifier")
				cancel()
				return emotionprocessing.Classification{}, fmt.Errorf(
					"classification interrupted: %w",
					ctx.Err(),
				)
			}),
			clockFunc(func() time.Time {
				calls = append(calls, "clock")
				return time.Time{}
			}),
			storeFunc(func(context.Context, emotionprocessing.EmotionLog) error {
				calls = append(calls, "storage")
				return nil
			}),
		)

		got, err := job.Process(ctx, validRequest())

		assertFailure(
			t,
			got,
			err,
			emotionprocessing.ErrorCategoryCancellation,
			context.Canceled,
		)
		assertCalls(t, calls, "classifier")
	})

	t.Run("between classification and clock", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var calls []string
		job := emotionprocessing.NewJob(
			classifierFunc(func(
				_ context.Context,
				_ string,
			) (emotionprocessing.Classification, error) {
				calls = append(calls, "classifier")
				cancel()
				return emotionprocessing.Classification{}, nil
			}),
			clockFunc(func() time.Time {
				calls = append(calls, "clock")
				return time.Time{}
			}),
			storeFunc(func(context.Context, emotionprocessing.EmotionLog) error {
				calls = append(calls, "storage")
				return nil
			}),
		)

		got, err := job.Process(ctx, validRequest())

		assertFailure(
			t,
			got,
			err,
			emotionprocessing.ErrorCategoryCancellation,
			context.Canceled,
		)
		assertCalls(t, calls, "classifier")
	})

	t.Run("between clock and persistence", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var calls []string
		job := emotionprocessing.NewJob(
			classifierFunc(func(
				_ context.Context,
				_ string,
			) (emotionprocessing.Classification, error) {
				calls = append(calls, "classifier")
				return emotionprocessing.Classification{}, nil
			}),
			clockFunc(func() time.Time {
				calls = append(calls, "clock")
				cancel()
				return time.Time{}
			}),
			storeFunc(func(context.Context, emotionprocessing.EmotionLog) error {
				calls = append(calls, "storage")
				return nil
			}),
		)

		got, err := job.Process(ctx, validRequest())

		assertFailure(
			t,
			got,
			err,
			emotionprocessing.ErrorCategoryCancellation,
			context.Canceled,
		)
		assertCalls(t, calls, "classifier", "clock")
	})

	t.Run("during persistence", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var calls []string
		job := emotionprocessing.NewJob(
			classifierFunc(func(
				_ context.Context,
				_ string,
			) (emotionprocessing.Classification, error) {
				calls = append(calls, "classifier")
				return emotionprocessing.Classification{}, nil
			}),
			clockFunc(func() time.Time {
				calls = append(calls, "clock")
				return time.Time{}
			}),
			storeFunc(func(ctx context.Context, _ emotionprocessing.EmotionLog) error {
				calls = append(calls, "storage")
				cancel()
				return fmt.Errorf("save interrupted: %w", ctx.Err())
			}),
		)

		got, err := job.Process(ctx, validRequest())

		assertFailure(
			t,
			got,
			err,
			emotionprocessing.ErrorCategoryCancellation,
			context.Canceled,
		)
		assertCalls(t, calls, "classifier", "clock", "storage")
	})
}

func TestJobProcessCategorizesWrappedAdapterContextErrors(t *testing.T) {
	tests := []struct {
		name          string
		classifierErr error
		storageErr    error
		cause         error
		expectedCalls []string
	}{
		{
			name:          "classifier wraps cancellation",
			classifierErr: fmt.Errorf("wrapped: %w", context.Canceled),
			cause:         context.Canceled,
			expectedCalls: []string{"classifier"},
		},
		{
			name:          "classifier wraps deadline",
			classifierErr: fmt.Errorf("wrapped: %w", context.DeadlineExceeded),
			cause:         context.DeadlineExceeded,
			expectedCalls: []string{"classifier"},
		},
		{
			name:          "storage wraps cancellation",
			storageErr:    fmt.Errorf("wrapped: %w", context.Canceled),
			cause:         context.Canceled,
			expectedCalls: []string{"classifier", "clock", "storage"},
		},
		{
			name:          "storage wraps deadline",
			storageErr:    fmt.Errorf("wrapped: %w", context.DeadlineExceeded),
			cause:         context.DeadlineExceeded,
			expectedCalls: []string{"classifier", "clock", "storage"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls []string
			job := recordingJob(
				&calls,
				emotionprocessing.Classification{},
				tt.classifierErr,
				tt.storageErr,
			)

			got, err := job.Process(context.Background(), validRequest())

			assertFailure(
				t,
				got,
				err,
				emotionprocessing.ErrorCategoryCancellation,
				tt.cause,
			)
			assertCalls(t, calls, tt.expectedCalls...)
		})
	}
}

func TestJobProcessReturnsCommittedLogWhenContextIsCanceledAfterSave(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	capturedAt := time.Date(2026, time.July, 30, 12, 0, 0, 0, time.UTC)
	classification := emotionprocessing.Classification{
		Emotion:    emotionprocessing.EmotionNeutral,
		Confidence: 0.88,
	}
	var persisted emotionprocessing.EmotionLog
	job := emotionprocessing.NewJob(
		classifierFunc(func(
			_ context.Context,
			_ string,
		) (emotionprocessing.Classification, error) {
			return classification, nil
		}),
		clockFunc(func() time.Time { return capturedAt }),
		storeFunc(func(_ context.Context, log emotionprocessing.EmotionLog) error {
			persisted = log
			cancel()
			return nil
		}),
	)

	got, err := job.Process(ctx, validRequest())
	if err != nil {
		t.Fatalf("Process() error = %v", err)
	}
	if got != persisted {
		t.Fatalf("Process() = %#v, persisted %#v", got, persisted)
	}
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("context error = %v, want context.Canceled", ctx.Err())
	}
}

func recordingJob(
	calls *[]string,
	classification emotionprocessing.Classification,
	classifierErr error,
	storageErr error,
) *emotionprocessing.Job {
	return emotionprocessing.NewJob(
		classifierFunc(func(
			_ context.Context,
			_ string,
		) (emotionprocessing.Classification, error) {
			*calls = append(*calls, "classifier")
			return classification, classifierErr
		}),
		clockFunc(func() time.Time {
			*calls = append(*calls, "clock")
			return time.Time{}
		}),
		storeFunc(func(context.Context, emotionprocessing.EmotionLog) error {
			*calls = append(*calls, "storage")
			return storageErr
		}),
	)
}

func validRequest() emotionprocessing.EmotionRequest {
	return emotionprocessing.EmotionRequest{
		UserID:      validUserID,
		ImageBase64: validPNGBase64,
	}
}

func validJPEGBase64(t *testing.T) string {
	t.Helper()

	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, color.White)
	var encoded bytes.Buffer
	if err := jpeg.Encode(&encoded, img, nil); err != nil {
		t.Fatalf("encode test JPEG: %v", err)
	}

	return base64.StdEncoding.EncodeToString(encoded.Bytes())
}

func assertFailure(
	t *testing.T,
	got emotionprocessing.EmotionLog,
	err error,
	wantCategory emotionprocessing.ErrorCategory,
	wantCause error,
) {
	t.Helper()

	if got != (emotionprocessing.EmotionLog{}) {
		t.Fatalf("Process() = %#v, want zero EmotionLog", got)
	}

	var jobErr *emotionprocessing.JobError
	if !errors.As(err, &jobErr) {
		t.Fatalf("Process() error = %v, want *JobError", err)
	}
	if jobErr.Category != wantCategory {
		t.Fatalf("error category = %q, want %q", jobErr.Category, wantCategory)
	}
	if wantCause != nil && !errors.Is(err, wantCause) {
		t.Fatalf("Process() error = %v, want cause %v", err, wantCause)
	}
}

func assertCalls(t *testing.T, got []string, want ...string) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("adapter calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("adapter calls = %v, want %v", got, want)
		}
	}
}
