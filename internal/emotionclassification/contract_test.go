package emotionclassification

import (
	"context"
	"image/color"
	"os"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
)

func TestONNXClassifierContractThroughJob(t *testing.T) {
	modelPath := os.Getenv("MODEL_PATH")
	runtimeLibraryPath := os.Getenv("ONNXRUNTIME_SHARED_LIBRARY_PATH")
	if modelPath == "" && runtimeLibraryPath == "" {
		t.Skip(
			"set MODEL_PATH and ONNXRUNTIME_SHARED_LIBRARY_PATH " +
				"to run the ONNX contract test",
		)
	}
	if modelPath == "" || runtimeLibraryPath == "" {
		t.Fatal(
			"MODEL_PATH and ONNXRUNTIME_SHARED_LIBRARY_PATH " +
				"must either both be set or both be absent",
		)
	}

	classifier, err := New(Config{
		ModelPath:          modelPath,
		RuntimeLibraryPath: runtimeLibraryPath,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		if closeErr := classifier.Close(); closeErr != nil {
			t.Errorf("Close() error = %v", closeErr)
		}
	})

	store := &recordingStore{}
	capturedAt := time.Date(2026, time.July, 31, 16, 0, 0, 0, time.UTC)
	job := emotionprocessing.NewJob(
		classifier,
		fixedClock{now: capturedAt},
		store,
	)
	got, err := job.Process(
		context.Background(),
		emotionprocessing.EmotionRequest{
			UserID:      "99999999-9999-4999-8999-999999999999",
			ImageBase64: encodePNG(t, color.Black),
		},
	)
	if err != nil {
		t.Fatalf("Process() error = %v", err)
	}

	validEmotion := got.Emotion == emotionprocessing.EmotionAngry ||
		got.Emotion == emotionprocessing.EmotionHappy ||
		got.Emotion == emotionprocessing.EmotionNeutral ||
		got.Emotion == emotionprocessing.EmotionSad
	if !validEmotion {
		t.Fatalf("emotion = %q, want a model label", got.Emotion)
	}
	if got.Confidence <= 0 || got.Confidence > 1 {
		t.Fatalf("confidence = %v, want value in (0, 1]", got.Confidence)
	}
	if len(store.logs) != 1 || store.logs[0] != got {
		t.Fatalf("persisted logs = %#v, want [%#v]", store.logs, got)
	}
}
