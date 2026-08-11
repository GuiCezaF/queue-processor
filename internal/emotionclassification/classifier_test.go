package emotionclassification

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
)

type deterministicInference struct {
	mu sync.Mutex

	logits     []float32
	runErr     error
	closeErr   error
	inputs     [][]uint8
	closeCalls int
	started    chan struct{}
	release    chan struct{}
}

func (i *deterministicInference) Run(
	ctx context.Context,
	input []uint8,
) ([]float32, error) {
	copied := append([]uint8(nil), input...)
	i.mu.Lock()
	i.inputs = append(i.inputs, copied)
	started := i.started
	release := i.release
	logits := append([]float32(nil), i.logits...)
	runErr := i.runErr
	i.mu.Unlock()

	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return logits, runErr
}

func (i *deterministicInference) Close() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.closeCalls++
	return i.closeErr
}

func (i *deterministicInference) inputCount() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return len(i.inputs)
}

func (i *deterministicInference) firstInput() []uint8 {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]uint8(nil), i.inputs[0]...)
}

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time {
	return c.now
}

type recordingStore struct {
	logs []emotionprocessing.EmotionLog
}

func (s *recordingStore) Save(
	_ context.Context,
	log emotionprocessing.EmotionLog,
) error {
	s.logs = append(s.logs, log)
	return nil
}

func TestClassifierThroughJobProducesDomainClassifications(t *testing.T) {
	capturedAt := time.Date(2026, time.July, 31, 13, 0, 0, 0, time.UTC)
	rawPNG := encodePNG(t, color.RGBA{R: 40, G: 100, B: 180, A: 255})
	jpegDataURL := "data:image/jpeg;base64," +
		encodeJPEG(t, color.RGBA{R: 40, G: 100, B: 180, A: 255})

	tests := []struct {
		name          string
		payload       string
		probabilities []float32
		wantEmotion   emotionprocessing.Emotion
	}{
		{
			name:          "angry from raw Base64",
			payload:       rawPNG,
			probabilities: []float32{0.7, 0.2, 0.07, 0.03},
			wantEmotion:   emotionprocessing.EmotionAngry,
		},
		{
			name:          "happy from data URL",
			payload:       jpegDataURL,
			probabilities: []float32{0.05, 0.75, 0.15, 0.05},
			wantEmotion:   emotionprocessing.EmotionHappy,
		},
		{
			name:          "neutral",
			payload:       rawPNG,
			probabilities: []float32{0.1, 0.15, 0.6, 0.15},
			wantEmotion:   emotionprocessing.EmotionNeutral,
		},
		{
			name:          "sad",
			payload:       jpegDataURL,
			probabilities: []float32{0.05, 0.1, 0.1, 0.75},
			wantEmotion:   emotionprocessing.EmotionSad,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adapter := &deterministicInference{logits: tt.probabilities}
			classifier := mustClassifier(t, adapter)
			store := &recordingStore{}
			job := emotionprocessing.NewJob(
				classifier,
				fixedClock{now: capturedAt},
				store,
			)

			got, err := job.Process(
				context.Background(),
				emotionprocessing.EmotionRequest{
					UserID:      "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
					ImageBase64: tt.payload,
				},
			)
			if err != nil {
				t.Fatalf("Process() error = %v", err)
			}

			wantConfidence := tt.probabilities[indexOfEmotion(tt.wantEmotion)]
			if got.Emotion != tt.wantEmotion {
				t.Fatalf("emotion = %q, want %q", got.Emotion, tt.wantEmotion)
			}
			assertFloat32Close(t, got.Confidence, wantConfidence)
			if len(store.logs) != 1 || store.logs[0] != got {
				t.Fatalf("persisted logs = %#v, want [%#v]", store.logs, got)
			}
			if got.CapturedAt != capturedAt {
				t.Fatalf("captured at = %v, want %v", got.CapturedAt, capturedAt)
			}
		})
	}
}

func TestClassifierTieKeepsFirstLabelInModelOrder(t *testing.T) {
	tests := []struct {
		name          string
		probabilities []float32
		want          emotionprocessing.Emotion
	}{
		{
			name:          "all labels tie",
			probabilities: []float32{0.25, 0.25, 0.25, 0.25},
			want:          emotionprocessing.EmotionAngry,
		},
		{
			name:          "happy precedes neutral and sad",
			probabilities: []float32{0.1, 0.3, 0.3, 0.3},
			want:          emotionprocessing.EmotionHappy,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			classifier := mustClassifier(
				t,
				&deterministicInference{logits: tt.probabilities},
			)

			got, err := classifier.Classify(
				context.Background(),
				encodePNG(t, color.White),
			)
			if err != nil {
				t.Fatalf("Classify() error = %v", err)
			}
			if got.Emotion != tt.want {
				t.Fatalf("emotion = %q, want %q", got.Emotion, tt.want)
			}
		})
	}
}

func TestInvalidPayloadDoesNotReachInferenceOrPersistence(t *testing.T) {
	adapter := &deterministicInference{logits: []float32{1, 0, 0, 0}}
	classifier := mustClassifier(t, adapter)
	store := &recordingStore{}
	job := emotionprocessing.NewJob(
		classifier,
		fixedClock{},
		store,
	)

	_, err := job.Process(
		context.Background(),
		emotionprocessing.EmotionRequest{
			UserID:      "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
			ImageBase64: "not Base64",
		},
	)
	if err == nil {
		t.Fatal("Process() error = nil, want validation failure")
	}
	var jobErr *emotionprocessing.JobError
	if !errors.As(err, &jobErr) ||
		jobErr.Category != emotionprocessing.ErrorCategoryValidation {
		t.Fatalf("Process() error = %v, want validation JobError", err)
	}
	if adapter.inputCount() != 0 {
		t.Fatalf("inference calls = %d, want 0", adapter.inputCount())
	}
	if len(store.logs) != 0 {
		t.Fatalf("persisted logs = %#v, want none", store.logs)
	}
}

func TestClassifierPrepares48x48GrayscaleUint8NHWCInput(t *testing.T) {
	sourceColor := color.RGBA{R: 200, G: 80, B: 20, A: 255}
	adapter := &deterministicInference{logits: []float32{1, 0, 0, 0}}
	classifier := mustClassifier(t, adapter)

	_, err := classifier.Classify(
		context.Background(),
		encodePNG(t, sourceColor),
	)
	if err != nil {
		t.Fatalf("Classify() error = %v", err)
	}

	input := adapter.firstInput()
	if len(input) != 1*1*48*48 {
		t.Fatalf("input length = %d, want tensor size 2304", len(input))
	}
	gray := color.GrayModel.Convert(sourceColor).(color.Gray)
	want := gray.Y
	for index, got := range input {
		if got != want {
			t.Fatalf("input[%d] = %v, want %v", index, got, want)
		}
	}
}

func TestClassifierUsesModelProbabilitiesWithoutApplyingSoftmax(t *testing.T) {
	classifier := mustClassifier(
		t,
		&deterministicInference{
			logits: []float32{0.1, 0.7, 0.15, 0.05},
		},
	)

	got, err := classifier.Classify(
		context.Background(),
		encodePNG(t, color.Black),
	)
	if err != nil {
		t.Fatalf("Classify() error = %v", err)
	}
	if got.Emotion != emotionprocessing.EmotionHappy {
		t.Fatalf("emotion = %q, want happy", got.Emotion)
	}
	if math.IsNaN(float64(got.Confidence)) ||
		math.IsInf(float64(got.Confidence), 0) {
		t.Fatalf("confidence = %v, want finite value", got.Confidence)
	}
}

func TestNewValidatesBothExplicitPaths(t *testing.T) {
	tests := []struct {
		name   string
		config Config
	}{
		{name: "missing model path", config: Config{}},
		{
			name: "missing runtime path",
			config: Config{
				ModelPath: artifactFile(t, "model.onnx"),
			},
		},
		{
			name: "model does not exist",
			config: Config{
				ModelPath:          filepath.Join(t.TempDir(), "missing.onnx"),
				RuntimeLibraryPath: artifactFile(t, "runtime.so"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := &fakeRuntime{}
			_, err := newWithRuntime(tt.config, runtime)
			if err == nil {
				t.Fatal("newWithRuntime() error = nil")
			}
			if len(runtime.events) != 0 {
				t.Fatalf("runtime events = %v, want none", runtime.events)
			}
		})
	}
}

func TestConstructionRollsBackEnvironmentAndReleasesGlobalSlot(t *testing.T) {
	sessionErr := errors.New("session failed")
	runtime := &fakeRuntime{newSessionErr: sessionErr}

	_, err := newWithRuntime(testConfig(t), runtime)
	if !errors.Is(err, sessionErr) {
		t.Fatalf("newWithRuntime() error = %v, want %v", err, sessionErr)
	}
	assertStrings(t, runtime.events, "initialize", "new session", "destroy environment")

	classifier := mustClassifier(
		t,
		&deterministicInference{logits: []float32{1, 0, 0, 0}},
	)
	if classifier == nil {
		t.Fatal("classifier after rollback = nil")
	}
}

func TestConstructionRollsBackFailedInitialization(t *testing.T) {
	initializeErr := errors.New("initialization failed after loading runtime")
	runtime := &fakeRuntime{initializeErr: initializeErr}

	_, err := newWithRuntime(testConfig(t), runtime)
	if !errors.Is(err, initializeErr) {
		t.Fatalf("newWithRuntime() error = %v, want %v", err, initializeErr)
	}
	assertStrings(t, runtime.events, "initialize", "destroy environment")

	classifier := mustClassifier(
		t,
		&deterministicInference{logits: []float32{1, 0, 0, 0}},
	)
	if classifier == nil {
		t.Fatal("classifier after initialization rollback = nil")
	}
}

func TestConstructionReportsRollbackFailure(t *testing.T) {
	sessionErr := errors.New("session failed")
	rollbackErr := errors.New("environment cleanup failed")
	runtime := &fakeRuntime{
		newSessionErr: sessionErr,
		destroyErr:    rollbackErr,
	}

	_, err := newWithRuntime(testConfig(t), runtime)
	if !errors.Is(err, sessionErr) || !errors.Is(err, rollbackErr) {
		t.Fatalf(
			"newWithRuntime() error = %v, want session and rollback errors",
			err,
		)
	}
}

func TestSecondClassifierIsRejectedWhileFirstIsActive(t *testing.T) {
	first := mustClassifier(
		t,
		&deterministicInference{logits: []float32{1, 0, 0, 0}},
	)

	_, err := newWithInference(
		&deterministicInference{logits: []float32{0, 1, 0, 0}},
	)
	if !errors.Is(err, errClassifierActive) {
		t.Fatalf("second classifier error = %v, want %v", err, errClassifierActive)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	replacement := mustClassifier(
		t,
		&deterministicInference{logits: []float32{0, 1, 0, 0}},
	)
	if replacement == nil {
		t.Fatal("replacement classifier = nil")
	}
}

func TestCloseIsIdempotentAndReusesResult(t *testing.T) {
	closeErr := errors.New("close failed")
	adapter := &deterministicInference{
		logits:   []float32{1, 0, 0, 0},
		closeErr: closeErr,
	}
	classifier, err := newWithInference(adapter)
	if err != nil {
		t.Fatalf("newWithInference() error = %v", err)
	}

	first := classifier.Close()
	second := classifier.Close()
	if first != second || !errors.Is(first, closeErr) {
		t.Fatalf("Close() errors = (%v, %v), want same wrapped result", first, second)
	}
	if adapter.closeCalls != 1 {
		t.Fatalf("adapter close calls = %d, want 1", adapter.closeCalls)
	}
}

func TestManagedInferenceClosesSessionBeforeEnvironment(t *testing.T) {
	runtime := &fakeRuntime{}
	classifier, err := newWithRuntime(testConfig(t), runtime)
	if err != nil {
		t.Fatalf("newWithRuntime() error = %v", err)
	}
	t.Cleanup(func() { _ = classifier.Close() })

	if err := classifier.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	assertStrings(
		t,
		runtime.events,
		"initialize",
		"new session",
		"destroy session",
		"destroy environment",
	)
}

func TestCloseWaitsForRunningClassificationAndRejectsLaterCalls(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	adapter := &deterministicInference{
		logits:  []float32{1, 0, 0, 0},
		started: started,
		release: release,
	}
	classifier, err := newWithInference(adapter)
	if err != nil {
		t.Fatalf("newWithInference() error = %v", err)
	}

	classifyDone := make(chan error, 1)
	go func() {
		_, classifyErr := classifier.Classify(
			context.Background(),
			encodePNG(t, color.White),
		)
		classifyDone <- classifyErr
	}()
	<-started

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- classifier.Close()
	}()

	select {
	case err := <-closeDone:
		t.Fatalf("Close() returned before inference completed: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(release)
	if err := <-classifyDone; err != nil {
		t.Fatalf("Classify() error = %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	_, err = classifier.Classify(context.Background(), encodePNG(t, color.White))
	if !errors.Is(err, errClassifierClosed) {
		t.Fatalf("Classify() after Close error = %v, want %v", err, errClassifierClosed)
	}
}

func TestClassificationCancellationIsWrappedForJob(t *testing.T) {
	started := make(chan struct{}, 1)
	adapter := &deterministicInference{
		logits:  []float32{1, 0, 0, 0},
		started: started,
		release: make(chan struct{}),
	}
	classifier := mustClassifier(t, adapter)
	store := &recordingStore{}
	job := emotionprocessing.NewJob(classifier, fixedClock{}, store)
	ctx, cancel := context.WithCancel(context.Background())
	payload := encodePNG(t, color.Black)

	done := make(chan error, 1)
	go func() {
		_, err := job.Process(
			ctx,
			emotionprocessing.EmotionRequest{
				UserID:      "ffffffff-ffff-4fff-8fff-ffffffffffff",
				ImageBase64: payload,
			},
		)
		done <- err
	}()
	<-started
	cancel()

	err := <-done
	var jobErr *emotionprocessing.JobError
	if !errors.As(err, &jobErr) ||
		jobErr.Category != emotionprocessing.ErrorCategoryCancellation ||
		!errors.Is(err, context.Canceled) {
		t.Fatalf("Process() error = %v, want cancellation JobError", err)
	}
	if len(store.logs) != 0 {
		t.Fatalf("persisted logs = %#v, want none", store.logs)
	}
}

type fakeRuntime struct {
	events        []string
	initializeErr error
	newSessionErr error
	destroyErr    error
	sessionErr    error
}

func (r *fakeRuntime) Initialize(string) error {
	r.events = append(r.events, "initialize")
	return r.initializeErr
}

func (r *fakeRuntime) NewSession(string) (inferenceSession, error) {
	r.events = append(r.events, "new session")
	if r.newSessionErr != nil {
		return nil, r.newSessionErr
	}
	return &fakeSession{runtime: r}, nil
}

func (r *fakeRuntime) DestroyEnvironment() error {
	r.events = append(r.events, "destroy environment")
	return r.destroyErr
}

type fakeSession struct {
	runtime *fakeRuntime
}

func (s *fakeSession) Run(
	context.Context,
	[]uint8,
) ([]float32, error) {
	return []float32{1, 0, 0, 0}, s.runtime.sessionErr
}

func (s *fakeSession) Close() error {
	s.runtime.events = append(s.runtime.events, "destroy session")
	return nil
}

func mustClassifier(t *testing.T, adapter inference) *Classifier {
	t.Helper()
	classifier, err := newWithInference(adapter)
	if err != nil {
		t.Fatalf("newWithInference() error = %v", err)
	}
	t.Cleanup(func() {
		if err := classifier.Close(); err != nil {
			t.Logf("classifier cleanup error: %v", err)
		}
	})
	return classifier
}

func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		ModelPath:          artifactFile(t, "model.onnx"),
		RuntimeLibraryPath: artifactFile(t, "runtime.so"),
	}
}

func artifactFile(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte("test artifact"), 0o600); err != nil {
		t.Fatalf("write test artifact: %v", err)
	}
	return path
}

func encodePNG(t *testing.T, fill color.Color) string {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, fill)
	var data bytes.Buffer
	if err := png.Encode(&data, img); err != nil {
		t.Fatalf("encode PNG: %v", err)
	}
	return base64.StdEncoding.EncodeToString(data.Bytes())
}

func encodeJPEG(t *testing.T, fill color.Color) string {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, fill)
	var data bytes.Buffer
	if err := jpeg.Encode(&data, img, nil); err != nil {
		t.Fatalf("encode JPEG: %v", err)
	}
	return base64.StdEncoding.EncodeToString(data.Bytes())
}

func indexOfEmotion(emotion emotionprocessing.Emotion) int {
	switch emotion {
	case emotionprocessing.EmotionAngry:
		return 0
	case emotionprocessing.EmotionHappy:
		return 1
	case emotionprocessing.EmotionNeutral:
		return 2
	case emotionprocessing.EmotionSad:
		return 3
	default:
		panic(fmt.Sprintf("unknown emotion %q", emotion))
	}
}

func assertFloat32Close(t *testing.T, got, want float32) {
	t.Helper()
	if math.Abs(float64(got-want)) > 1e-6 {
		t.Fatalf("value = %v, want %v", got, want)
	}
}

func assertStrings(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("events = %v, want %v", got, want)
		}
	}
}
