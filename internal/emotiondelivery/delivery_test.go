package emotiondelivery

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
)

type jobFunc func(context.Context, emotionprocessing.EmotionRequest) (emotionprocessing.EmotionLog, error)

func (f jobFunc) Process(
	ctx context.Context,
	request emotionprocessing.EmotionRequest,
) (emotionprocessing.EmotionLog, error) {
	return f(ctx, request)
}

type memorySource struct {
	events     chan sourceEvent
	consumeErr error
	closeErr   error

	mu         sync.Mutex
	consumeCtx context.Context
	closeCalls int
}

func newMemorySource(buffer int) *memorySource {
	return &memorySource{events: make(chan sourceEvent, buffer)}
}

func (s *memorySource) consume(ctx context.Context) (<-chan sourceEvent, error) {
	s.mu.Lock()
	s.consumeCtx = ctx
	s.mu.Unlock()
	return s.events, s.consumeErr
}

func (s *memorySource) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return s.closeErr
}

type recordingAcknowledger struct {
	mu sync.Mutex

	ackErr  error
	nackErr error
	calls   []settlement
}

type settlement struct {
	kind     string
	multiple bool
	requeue  bool
}

func (a *recordingAcknowledger) Ack(multiple bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, settlement{kind: "ack", multiple: multiple})
	return a.ackErr
}

func (a *recordingAcknowledger) Nack(multiple, requeue bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, settlement{
		kind:     "nack",
		multiple: multiple,
		requeue:  requeue,
	})
	return a.nackErr
}

func (a *recordingAcknowledger) snapshot() []settlement {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]settlement(nil), a.calls...)
}

func TestRunConvertsRequestAndAcknowledgesOnlyAfterJobSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	source := newMemorySource(1)
	acknowledger := &recordingAcknowledger{}
	source.events <- sourceEvent{message: &message{
		body:         []byte(`{"image":"exact-image","user_id":"00042"}`),
		acknowledger: acknowledger,
	}}

	var received emotionprocessing.EmotionRequest
	delivery := mustDelivery(t, jobFunc(func(
		_ context.Context,
		request emotionprocessing.EmotionRequest,
	) (emotionprocessing.EmotionLog, error) {
		received = request
		assertSettlements(t, acknowledger)
		cancel()
		return emotionprocessing.EmotionLog{}, nil
	}), source)

	err := delivery.Run(ctx)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	want := emotionprocessing.EmotionRequest{UserID: "00042", ImageBase64: "exact-image"}
	if received != want {
		t.Fatalf("job request = %#v, want %#v", received, want)
	}
	assertSettlements(t, acknowledger, settlement{kind: "ack"})
}

func TestRunRejectsCategorizedJobFailuresAndContinues(t *testing.T) {
	categories := []emotionprocessing.ErrorCategory{
		emotionprocessing.ErrorCategoryValidation,
		emotionprocessing.ErrorCategoryClassification,
		emotionprocessing.ErrorCategoryPersistence,
	}

	for _, category := range categories {
		t.Run(string(category), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			source := newMemorySource(2)
			rejected := &recordingAcknowledger{}
			completed := &recordingAcknowledger{}
			source.events <- messageEvent(`{"image":"first","user_id":"1"}`, rejected)
			source.events <- messageEvent(`{"image":"second","user_id":"2"}`, completed)

			calls := 0
			cause := errors.New("job failed")
			delivery := mustDelivery(t, jobFunc(func(
				_ context.Context,
				_ emotionprocessing.EmotionRequest,
			) (emotionprocessing.EmotionLog, error) {
				calls++
				if calls == 1 {
					return emotionprocessing.EmotionLog{}, &emotionprocessing.JobError{
						Category: category,
						Err:      cause,
					}
				}
				cancel()
				return emotionprocessing.EmotionLog{}, nil
			}), source)

			err := delivery.Run(ctx)

			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run() error = %v, want context.Canceled", err)
			}
			if calls != 2 {
				t.Fatalf("job calls = %d, want 2", calls)
			}
			assertSettlements(
				t,
				rejected,
				settlement{kind: "nack", requeue: false},
			)
			assertSettlements(t, completed, settlement{kind: "ack"})
		})
	}
}

func TestRunRejectsMalformedJSONWithoutCallingJob(t *testing.T) {
	source := newMemorySource(2)
	acknowledger := &recordingAcknowledger{}
	terminalCause := errors.New("test stream stopped")
	source.events <- messageEvent(`{"image":`, acknowledger)
	source.events <- sourceEvent{err: terminalCause}

	calls := 0
	delivery := mustDelivery(t, jobFunc(func(
		context.Context,
		emotionprocessing.EmotionRequest,
	) (emotionprocessing.EmotionLog, error) {
		calls++
		return emotionprocessing.EmotionLog{}, nil
	}), source)

	err := delivery.Run(context.Background())

	if !errors.Is(err, terminalCause) {
		t.Fatalf("Run() error = %v, want terminal cause", err)
	}
	if calls != 0 {
		t.Fatalf("job calls = %d, want 0", calls)
	}
	assertSettlements(
		t,
		acknowledger,
		settlement{kind: "nack", requeue: false},
	)
}

func TestRunReturnsAckFailureWithoutSecondSettlement(t *testing.T) {
	cause := errors.New("ack unavailable")
	acknowledger := &recordingAcknowledger{ackErr: cause}
	source := newMemorySource(1)
	source.events <- messageEvent(`{"image":"image","user_id":"1"}`, acknowledger)
	delivery := mustDelivery(t, successfulJob, source)

	err := delivery.Run(context.Background())

	if !errors.Is(err, cause) {
		t.Fatalf("Run() error = %v, want ack cause", err)
	}
	assertSettlements(t, acknowledger, settlement{kind: "ack"})
}

func TestRunReturnsNackFailureAndOriginalFailure(t *testing.T) {
	tests := []struct {
		name string
		body string
		job  Job
	}{
		{
			name: "decode",
			body: "{",
			job:  successfulJob,
		},
		{
			name: "job",
			body: `{"image":"image","user_id":"1"}`,
			job: jobFunc(func(
				context.Context,
				emotionprocessing.EmotionRequest,
			) (emotionprocessing.EmotionLog, error) {
				return emotionprocessing.EmotionLog{}, &emotionprocessing.JobError{
					Category: emotionprocessing.ErrorCategoryPersistence,
					Err:      errOriginalJob,
				}
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nackCause := errors.New("nack unavailable")
			acknowledger := &recordingAcknowledger{nackErr: nackCause}
			source := newMemorySource(1)
			source.events <- messageEvent(tt.body, acknowledger)
			delivery := mustDelivery(t, tt.job, source)

			err := delivery.Run(context.Background())

			if !errors.Is(err, nackCause) {
				t.Fatalf("Run() error = %v, want nack cause", err)
			}
			if tt.name == "job" && !errors.Is(err, errOriginalJob) {
				t.Fatalf("Run() error = %v, want original job cause", err)
			}
			if tt.name == "decode" && err == nil {
				t.Fatal("Run() error = nil, want decode error")
			}
			assertSettlements(
				t,
				acknowledger,
				settlement{kind: "nack", requeue: false},
			)
		})
	}
}

func TestRunCancellationBeforeReceiveDoesNotStartJobOrSettle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	source := newMemorySource(1)
	acknowledger := &recordingAcknowledger{}
	source.events <- messageEvent(`{"image":"image","user_id":"1"}`, acknowledger)
	calls := 0
	delivery := mustDelivery(t, jobFunc(func(
		context.Context,
		emotionprocessing.EmotionRequest,
	) (emotionprocessing.EmotionLog, error) {
		calls++
		return emotionprocessing.EmotionLog{}, nil
	}), source)

	err := delivery.Run(ctx)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	if calls != 0 {
		t.Fatalf("job calls = %d, want 0", calls)
	}
	assertSettlements(t, acknowledger)
}

func TestRunCancellationDuringJobLeavesCurrentAndLaterMessagesUnsettled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	source := newMemorySource(2)
	current := &recordingAcknowledger{}
	later := &recordingAcknowledger{}
	source.events <- messageEvent(`{"image":"first","user_id":"1"}`, current)
	source.events <- messageEvent(`{"image":"second","user_id":"2"}`, later)

	started := make(chan struct{})
	calls := 0
	delivery := mustDelivery(t, jobFunc(func(
		ctx context.Context,
		_ emotionprocessing.EmotionRequest,
	) (emotionprocessing.EmotionLog, error) {
		calls++
		close(started)
		<-ctx.Done()
		return emotionprocessing.EmotionLog{}, &emotionprocessing.JobError{
			Category: emotionprocessing.ErrorCategoryCancellation,
			Err:      fmt.Errorf("job interrupted: %w", ctx.Err()),
		}
	}), source)

	result := make(chan error, 1)
	go func() {
		result <- delivery.Run(ctx)
	}()
	<-started
	cancel()

	err := <-result
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	if shutdownErr := delivery.Shutdown(ctx); !errors.Is(
		shutdownErr,
		context.Canceled,
	) {
		t.Fatalf("Shutdown() error = %v, want context.Canceled", shutdownErr)
	}
	if calls != 1 {
		t.Fatalf("job calls = %d, want 1", calls)
	}
	assertSettlements(t, current)
	assertSettlements(t, later)
}

func TestRunUnknownErrorsAreTerminalAndUnsettled(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "uncategorized", err: errors.New("surprise")},
		{
			name: "unknown category",
			err: &emotionprocessing.JobError{
				Category: emotionprocessing.ErrorCategory("future"),
				Err:      errors.New("future failure"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := newMemorySource(1)
			acknowledger := &recordingAcknowledger{}
			source.events <- messageEvent(
				`{"image":"image","user_id":"1"}`,
				acknowledger,
			)
			delivery := mustDelivery(t, jobFunc(func(
				context.Context,
				emotionprocessing.EmotionRequest,
			) (emotionprocessing.EmotionLog, error) {
				return emotionprocessing.EmotionLog{}, tt.err
			}), source)

			err := delivery.Run(context.Background())

			if !errors.Is(err, tt.err) {
				t.Fatalf("Run() error = %v, want original error", err)
			}
			assertSettlements(t, acknowledger)
		})
	}
}

func TestRunPreservesUnexpectedSourceCause(t *testing.T) {
	cause := errors.New("connection reset")
	source := newMemorySource(1)
	source.events <- sourceEvent{err: cause}
	delivery := mustDelivery(t, successfulJob, source)

	err := delivery.Run(context.Background())

	if !errors.Is(err, cause) {
		t.Fatalf("Run() error = %v, want stream cause", err)
	}
}

func TestShutdownIsIdempotent(t *testing.T) {
	cause := errors.New("close failed")
	source := newMemorySource(0)
	source.closeErr = cause
	delivery := mustDelivery(t, successfulJob, source)

	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := delivery.Shutdown(ctx)
		cancel()
		if !errors.Is(err, cause) {
			t.Fatalf("Shutdown() #%d error = %v, want cause", i+1, err)
		}
	}

	source.mu.Lock()
	defer source.mu.Unlock()
	if source.closeCalls != 1 {
		t.Fatalf("source close calls = %d, want 1", source.closeCalls)
	}
}

var (
	errOriginalJob = errors.New("original job failure")
	successfulJob  = jobFunc(func(
		context.Context,
		emotionprocessing.EmotionRequest,
	) (emotionprocessing.EmotionLog, error) {
		return emotionprocessing.EmotionLog{}, nil
	})
)

func mustDelivery(t *testing.T, job Job, source source) *Delivery {
	t.Helper()

	delivery, err := newDelivery(job, source)
	if err != nil {
		t.Fatalf("newDelivery() error = %v", err)
	}
	return delivery
}

func messageEvent(body string, acknowledger acknowledger) sourceEvent {
	return sourceEvent{message: &message{
		body:         []byte(body),
		acknowledger: acknowledger,
	}}
}

func assertSettlements(
	t *testing.T,
	acknowledger *recordingAcknowledger,
	want ...settlement,
) {
	t.Helper()

	got := acknowledger.snapshot()
	if len(got) != len(want) {
		t.Fatalf("settlements = %#v, want %#v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("settlements = %#v, want %#v", got, want)
		}
	}
}

func TestRunCancellationStopsInternalConsumerContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	source := newMemorySource(0)
	delivery := mustDelivery(t, successfulJob, source)

	result := make(chan error, 1)
	go func() {
		result <- delivery.Run(ctx)
	}()

	deadline := time.After(time.Second)
	for {
		source.mu.Lock()
		consumeCtx := source.consumeCtx
		source.mu.Unlock()
		if consumeCtx != nil {
			cancel()
			if err := <-result; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run() error = %v, want context.Canceled", err)
			}
			if !errors.Is(consumeCtx.Err(), context.Canceled) {
				t.Fatalf("consumer context error = %v, want canceled", consumeCtx.Err())
			}
			return
		}

		select {
		case <-deadline:
			t.Fatal("consumer did not start")
		default:
			time.Sleep(time.Millisecond)
		}
	}
}
