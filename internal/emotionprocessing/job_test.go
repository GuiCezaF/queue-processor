package emotionprocessing_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
)

const validPNGBase64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="

type deterministicClassifier struct {
	results map[string]emotionprocessing.Classification
	err     error
}

func (c deterministicClassifier) Classify(
	_ context.Context,
	imageBase64 string,
) (emotionprocessing.Classification, error) {
	if c.err != nil {
		return emotionprocessing.Classification{}, c.err
	}

	result, ok := c.results[imageBase64]
	if !ok {
		return emotionprocessing.Classification{}, fmt.Errorf("unexpected image")
	}

	return result, nil
}

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time {
	return c.now
}

type memoryEmotionLogStore struct {
	logs []emotionprocessing.EmotionLog
	err  error
}

func (s *memoryEmotionLogStore) Save(
	_ context.Context,
	log emotionprocessing.EmotionLog,
) error {
	if s.err != nil {
		return s.err
	}

	s.logs = append(s.logs, log)
	return nil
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

	tests := []struct {
		name           string
		request        emotionprocessing.EmotionRequest
		expectedUserID int64
		classification emotionprocessing.Classification
	}{
		{
			name: "raw Base64",
			request: emotionprocessing.EmotionRequest{
				UserID:      "123",
				ImageBase64: validPNGBase64,
			},
			expectedUserID: 123,
			classification: emotionprocessing.Classification{
				Emotion:    emotionprocessing.EmotionHappy,
				Confidence: 0.91,
			},
		},
		{
			name: "data URL",
			request: emotionprocessing.EmotionRequest{
				UserID:      "456",
				ImageBase64: "data:image/png;base64," + validPNGBase64,
			},
			expectedUserID: 456,
			classification: emotionprocessing.Classification{
				Emotion:    emotionprocessing.EmotionNeutral,
				Confidence: 0.82,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &memoryEmotionLogStore{}
			job := emotionprocessing.NewJob(
				deterministicClassifier{
					results: map[string]emotionprocessing.Classification{
						tt.request.ImageBase64: tt.classification,
					},
				},
				fixedClock{now: capturedAt},
				store,
			)

			got, err := job.Process(context.Background(), tt.request)
			if err != nil {
				t.Fatalf("Process() error = %v", err)
			}

			expected := emotionprocessing.EmotionLog{
				UserID:     tt.expectedUserID,
				Emotion:    tt.classification.Emotion,
				Confidence: tt.classification.Confidence,
				CapturedAt: capturedAt.UTC(),
			}

			if got != expected {
				t.Fatalf("Process() = %#v, want %#v", got, expected)
			}

			if len(store.logs) != 1 {
				t.Fatalf("persisted logs = %d, want 1", len(store.logs))
			}

			if store.logs[0] != expected {
				t.Fatalf("persisted log = %#v, want %#v", store.logs[0], expected)
			}
		})
	}
}

func TestJobProcessCategorizesErrors(t *testing.T) {
	classification := emotionprocessing.Classification{
		Emotion:    emotionprocessing.EmotionSad,
		Confidence: 0.73,
	}

	t.Run("validation", func(t *testing.T) {
		job := emotionprocessing.NewJob(
			deterministicClassifier{},
			fixedClock{},
			&memoryEmotionLogStore{},
		)

		_, err := job.Process(
			context.Background(),
			emotionprocessing.EmotionRequest{UserID: "not-a-number"},
		)

		assertErrorCategory(
			t,
			err,
			emotionprocessing.ErrorCategoryValidation,
		)
	})

	t.Run("classification", func(t *testing.T) {
		cause := errors.New("classifier unavailable")
		job := emotionprocessing.NewJob(
			deterministicClassifier{err: cause},
			fixedClock{},
			&memoryEmotionLogStore{},
		)

		_, err := job.Process(
			context.Background(),
			emotionprocessing.EmotionRequest{UserID: "123"},
		)

		assertErrorCategory(
			t,
			err,
			emotionprocessing.ErrorCategoryClassification,
		)
		if !errors.Is(err, cause) {
			t.Fatalf("Process() error does not wrap classifier cause")
		}
	})

	t.Run("persistence", func(t *testing.T) {
		cause := errors.New("storage unavailable")
		request := emotionprocessing.EmotionRequest{
			UserID:      "123",
			ImageBase64: validPNGBase64,
		}
		job := emotionprocessing.NewJob(
			deterministicClassifier{
				results: map[string]emotionprocessing.Classification{
					request.ImageBase64: classification,
				},
			},
			fixedClock{},
			&memoryEmotionLogStore{err: cause},
		)

		_, err := job.Process(context.Background(), request)

		assertErrorCategory(
			t,
			err,
			emotionprocessing.ErrorCategoryPersistence,
		)
		if !errors.Is(err, cause) {
			t.Fatalf("Process() error does not wrap storage cause")
		}
	})
}

func assertErrorCategory(
	t *testing.T,
	err error,
	expected emotionprocessing.ErrorCategory,
) {
	t.Helper()

	var jobErr *emotionprocessing.JobError
	if !errors.As(err, &jobErr) {
		t.Fatalf("Process() error = %v, want *JobError", err)
	}

	if jobErr.Category != expected {
		t.Fatalf("error category = %q, want %q", jobErr.Category, expected)
	}
}
