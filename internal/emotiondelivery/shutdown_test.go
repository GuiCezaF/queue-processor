package emotiondelivery

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
)

func TestShutdownAllowsCurrentJobToFinishAndAckWithinGrace(t *testing.T) {
	runCtx, cancelRun := context.WithCancel(context.Background())
	source := newMemorySource(1)
	acknowledger := &recordingAcknowledger{}
	source.events <- messageEvent(
		`{"image":"image","user_id":"1"}`,
		acknowledger,
	)

	started := make(chan struct{})
	release := make(chan struct{})
	delivery := mustDelivery(t, jobFunc(func(
		context.Context,
		emotionprocessing.EmotionRequest,
	) (emotionprocessing.EmotionLog, error) {
		close(started)
		<-release
		return emotionprocessing.EmotionLog{}, nil
	}), source)

	runResult := make(chan error, 1)
	go func() { runResult <- delivery.Run(runCtx) }()
	<-started
	cancelRun()
	if err := <-runResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancelShutdown()
	shutdownResult := make(chan error, 1)
	go func() { shutdownResult <- delivery.Shutdown(shutdownCtx) }()

	select {
	case err := <-shutdownResult:
		t.Fatalf("Shutdown() returned before job completion: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	assertSettlements(t, acknowledger)
	close(release)

	if err := <-shutdownResult; err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
	assertSettlements(t, acknowledger, settlement{kind: "ack"})
	if source.closeCalls != 1 {
		t.Fatalf("source close calls = %d, want 1", source.closeCalls)
	}
}

func TestShutdownTimeoutCancelsJobWithoutSettlement(t *testing.T) {
	runCtx, cancelRun := context.WithCancel(context.Background())
	source := newMemorySource(1)
	acknowledger := &recordingAcknowledger{}
	source.events <- messageEvent(
		`{"image":"image","user_id":"1"}`,
		acknowledger,
	)

	started := make(chan struct{})
	jobExited := make(chan struct{})
	delivery := mustDelivery(t, jobFunc(func(
		ctx context.Context,
		_ emotionprocessing.EmotionRequest,
	) (emotionprocessing.EmotionLog, error) {
		close(started)
		<-ctx.Done()
		close(jobExited)
		return emotionprocessing.EmotionLog{}, &emotionprocessing.JobError{
			Category: emotionprocessing.ErrorCategoryCancellation,
			Err:      ctx.Err(),
		}
	}), source)

	runResult := make(chan error, 1)
	go func() { runResult <- delivery.Run(runCtx) }()
	<-started
	cancelRun()
	if err := <-runResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(
		context.Background(),
		20*time.Millisecond,
	)
	defer cancelShutdown()
	err := delivery.Shutdown(shutdownCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown() error = %v, want deadline exceeded", err)
	}
	select {
	case <-jobExited:
	default:
		t.Fatal("job did not converge after forced cancellation")
	}
	assertSettlements(t, acknowledger)
	if source.closeCalls != 1 {
		t.Fatalf("source close calls = %d, want 1", source.closeCalls)
	}
}
