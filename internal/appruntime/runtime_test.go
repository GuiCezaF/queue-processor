package appruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/config"
	"github.com/GuiCezaF/queue-processor/internal/emotiondelivery"
	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
)

type runtimeRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *runtimeRecorder) add(event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *runtimeRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

type fakeStorage struct {
	recorder *runtimeRecorder
	closeErr error
	calls    int
}

func (*fakeStorage) Save(context.Context, emotionprocessing.EmotionLog) error {
	return nil
}

func (s *fakeStorage) Close() error {
	s.calls++
	s.recorder.add("close storage")
	return s.closeErr
}

type fakeClassifier struct {
	recorder *runtimeRecorder
	closeErr error
	calls    int
}

func (*fakeClassifier) Classify(
	context.Context,
	string,
) (emotionprocessing.Classification, error) {
	return emotionprocessing.Classification{}, nil
}

func (c *fakeClassifier) Close() error {
	c.calls++
	c.recorder.add("close classifier")
	return c.closeErr
}

type fakeManagedRunner struct {
	runFunc      func(context.Context) error
	shutdownFunc func(context.Context) error
}

func (r *fakeManagedRunner) Run(ctx context.Context) error {
	return r.runFunc(ctx)
}

func (r *fakeManagedRunner) Shutdown(ctx context.Context) error {
	return r.shutdownFunc(ctx)
}

type staticClock struct{}

func (staticClock) Now() time.Time { return time.Time{} }

func TestRunBuildsInOrderAndRollsBackAcquiredResourcesInReverse(t *testing.T) {
	cfg := runtimeConfig(t)
	recorder := &runtimeRecorder{}
	storageCloseErr := errors.New("storage close failed")
	classifierCloseErr := errors.New("classifier close failed")
	deliveryCloseErr := errors.New("delivery close failed")
	httpErr := errors.New("HTTP construction failed")
	store := &fakeStorage{recorder: recorder, closeErr: storageCloseErr}
	model := &fakeClassifier{recorder: recorder, closeErr: classifierCloseErr}
	delivery := &fakeManagedRunner{
		shutdownFunc: func(context.Context) error {
			recorder.add("close delivery")
			return deliveryCloseErr
		},
	}

	err := run(context.Background(), cfg, factories{
		storage: func(context.Context, config.Config) (storage, error) {
			recorder.add("build storage")
			return store, nil
		},
		classifier: func(config.Config) (classifier, error) {
			recorder.add("build classifier")
			return model, nil
		},
		delivery: func(string, emotiondelivery.Job) (managedRunner, error) {
			recorder.add("build delivery")
			return delivery, nil
		},
		http: func(string) (managedRunner, error) {
			recorder.add("build HTTP")
			return nil, httpErr
		},
		clock: staticClock{},
	})

	for _, cause := range []error{
		httpErr,
		deliveryCloseErr,
		classifierCloseErr,
		storageCloseErr,
	} {
		if !errors.Is(err, cause) {
			t.Fatalf("Run() error = %v, want cause %v", err, cause)
		}
	}
	assertRuntimeEvents(t, recorder.snapshot(),
		"build storage",
		"build classifier",
		"build delivery",
		"build HTTP",
		"close delivery",
		"close classifier",
		"close storage",
	)
	if store.calls != 1 || model.calls != 1 {
		t.Fatalf("close calls = storage %d, classifier %d; want one each", store.calls, model.calls)
	}
}

func TestRunUsesSameChildContextConcurrentlyAndShutsDownInOrder(t *testing.T) {
	cfg := runtimeConfig(t)
	recorder := &runtimeRecorder{}
	store := &fakeStorage{recorder: recorder}
	model := &fakeClassifier{recorder: recorder}
	httpFailure := errors.New("listener failed")
	httpStarted := make(chan struct{})
	deliveryStarted := make(chan struct{})
	var httpCtx, deliveryCtx context.Context

	http := &fakeManagedRunner{
		runFunc: func(ctx context.Context) error {
			httpCtx = ctx
			close(httpStarted)
			<-deliveryStarted
			return httpFailure
		},
		shutdownFunc: func(context.Context) error {
			if httpCtx.Err() == nil {
				t.Error("HTTP shutdown started before shared context cancellation")
			}
			recorder.add("shutdown HTTP")
			return nil
		},
	}
	delivery := &fakeManagedRunner{
		runFunc: func(ctx context.Context) error {
			deliveryCtx = ctx
			close(deliveryStarted)
			<-ctx.Done()
			return ctx.Err()
		},
		shutdownFunc: func(context.Context) error {
			if deliveryCtx.Err() == nil {
				t.Error("delivery shutdown started before intake cancellation")
			}
			recorder.add("shutdown delivery")
			return nil
		},
	}

	err := run(context.Background(), cfg, successfulFactories(
		recorder,
		store,
		model,
		delivery,
		http,
	))
	if !errors.Is(err, httpFailure) {
		t.Fatalf("Run() error = %v, want HTTP failure", err)
	}
	<-httpStarted
	if httpCtx != deliveryCtx {
		t.Fatal("HTTP and delivery did not receive the same child context")
	}
	assertRuntimeEvents(t, recorder.snapshot(),
		"build storage",
		"build classifier",
		"build delivery",
		"build HTTP",
		"shutdown HTTP",
		"shutdown delivery",
		"close classifier",
		"close storage",
	)
}

func TestRunExternalCancellationIsCleanAndClosesEachResourceOnce(t *testing.T) {
	cfg := runtimeConfig(t)
	recorder := &runtimeRecorder{}
	store := &fakeStorage{recorder: recorder}
	model := &fakeClassifier{recorder: recorder}
	started := make(chan struct{}, 2)
	waitForCancellation := func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	httpShutdownCalls := 0
	deliveryShutdownCalls := 0
	http := &fakeManagedRunner{
		runFunc: waitForCancellation,
		shutdownFunc: func(context.Context) error {
			httpShutdownCalls++
			return nil
		},
	}
	delivery := &fakeManagedRunner{
		runFunc: waitForCancellation,
		shutdownFunc: func(context.Context) error {
			deliveryShutdownCalls++
			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- run(ctx, cfg, successfulFactories(
			recorder,
			store,
			model,
			delivery,
			http,
		))
	}()
	<-started
	<-started
	cancel()

	if err := <-result; err != nil {
		t.Fatalf("Run() error = %v, want clean cancellation", err)
	}
	if httpShutdownCalls != 1 || deliveryShutdownCalls != 1 ||
		store.calls != 1 || model.calls != 1 {
		t.Fatalf(
			"closure calls = HTTP %d, delivery %d, classifier %d, storage %d",
			httpShutdownCalls,
			deliveryShutdownCalls,
			model.calls,
			store.calls,
		)
	}
}

func TestRunJoinsSimultaneousRunnerAndShutdownFailures(t *testing.T) {
	cfg := runtimeConfig(t)
	recorder := &runtimeRecorder{}
	storeCloseErr := errors.New("storage close failed")
	modelCloseErr := errors.New("classifier close failed")
	httpRunErr := errors.New("HTTP run failed")
	deliveryRunErr := errors.New("delivery run failed")
	httpShutdownErr := errors.New("HTTP shutdown failed")
	deliveryShutdownErr := errors.New("delivery shutdown failed")
	store := &fakeStorage{recorder: recorder, closeErr: storeCloseErr}
	model := &fakeClassifier{recorder: recorder, closeErr: modelCloseErr}
	release := make(chan struct{})
	started := make(chan struct{}, 2)
	runner := func(cause error) func(context.Context) error {
		return func(context.Context) error {
			started <- struct{}{}
			<-release
			return cause
		}
	}
	http := &fakeManagedRunner{
		runFunc:      runner(httpRunErr),
		shutdownFunc: func(context.Context) error { return httpShutdownErr },
	}
	delivery := &fakeManagedRunner{
		runFunc:      runner(deliveryRunErr),
		shutdownFunc: func(context.Context) error { return deliveryShutdownErr },
	}

	result := make(chan error, 1)
	go func() {
		result <- run(context.Background(), cfg, successfulFactories(
			recorder,
			store,
			model,
			delivery,
			http,
		))
	}()
	<-started
	<-started
	close(release)
	err := <-result

	for _, cause := range []error{
		httpRunErr,
		deliveryRunErr,
		httpShutdownErr,
		deliveryShutdownErr,
		modelCloseErr,
		storeCloseErr,
	} {
		if !errors.Is(err, cause) {
			t.Fatalf("Run() error = %v, want cause %v", err, cause)
		}
	}
}

func successfulFactories(
	recorder *runtimeRecorder,
	store storage,
	model classifier,
	delivery managedRunner,
	http managedRunner,
) factories {
	return factories{
		storage: func(context.Context, config.Config) (storage, error) {
			recorder.add("build storage")
			return store, nil
		},
		classifier: func(config.Config) (classifier, error) {
			recorder.add("build classifier")
			return model, nil
		},
		delivery: func(string, emotiondelivery.Job) (managedRunner, error) {
			recorder.add("build delivery")
			return delivery, nil
		},
		http: func(string) (managedRunner, error) {
			recorder.add("build HTTP")
			return http, nil
		},
		clock: staticClock{},
	}
}

func runtimeConfig(t *testing.T) config.Config {
	t.Helper()
	model := filepath.Join(t.TempDir(), "model.onnx")
	runtime := filepath.Join(t.TempDir(), "runtime.so")
	for _, path := range []string{model, runtime} {
		if err := os.WriteFile(path, []byte("artifact"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return config.Config{
		HTTPAddr:           ":8080",
		RabbitMQConn:       "amqp://example",
		PostgresConn:       "postgres://example",
		ModelPath:          model,
		RuntimeLibraryPath: runtime,
	}
}

func assertRuntimeEvents(t *testing.T, got []string, want ...string) {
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
