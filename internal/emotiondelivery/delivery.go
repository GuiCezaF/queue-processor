package emotiondelivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
)

type EmotionRequest = emotionprocessing.EmotionRequest
type EmotionLog = emotionprocessing.EmotionLog

type Job interface {
	Process(context.Context, EmotionRequest) (EmotionLog, error)
}

type Delivery struct {
	job    Job
	source source

	mu           sync.Mutex
	intakeCancel context.CancelFunc
	current      *runningJob
	stopping     bool

	shutdownOnce sync.Once
	shutdownErr  error
}

type runningJob struct {
	done   chan struct{}
	cancel context.CancelFunc
	err    error
}

type requestPayload struct {
	Image  string `json:"image"`
	UserID string `json:"user_id"`
}

type acknowledger interface {
	Ack(multiple bool) error
	Nack(multiple, requeue bool) error
}

type message struct {
	body         []byte
	acknowledger acknowledger
}

type sourceEvent struct {
	message *message
	err     error
}

type source interface {
	consume(context.Context) (<-chan sourceEvent, error)
	close() error
}

func newDelivery(job Job, source source) (*Delivery, error) {
	if job == nil {
		return nil, errors.New("emotion delivery job is required")
	}
	if source == nil {
		return nil, errors.New("emotion delivery source is required")
	}
	return &Delivery{job: job, source: source}, nil
}

func (d *Delivery) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("emotion delivery context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	intakeCtx, stopIntake := context.WithCancel(ctx)
	d.mu.Lock()
	d.intakeCancel = stopIntake
	d.mu.Unlock()
	defer stopIntake()

	events, err := d.source.consume(intakeCtx)
	if err != nil {
		return fmt.Errorf("start consuming emotion requests: %w", err)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, ok := <-events:
			if !ok {
				if err := ctx.Err(); err != nil {
					return err
				}
				return errors.New("emotion request stream closed unexpectedly")
			}
			if event.err != nil {
				return fmt.Errorf("consume emotion requests: %w", event.err)
			}
			if event.message == nil {
				return errors.New("emotion request stream produced an empty event")
			}
			if err := ctx.Err(); err != nil {
				return err
			}

			current := d.startJob(ctx, *event.message)
			if current == nil {
				if err := ctx.Err(); err != nil {
					return err
				}
				return errors.New("emotion delivery is shutting down")
			}
			select {
			case <-ctx.Done():
				// Intake stops now; the running job remains alive for Shutdown.
				stopIntake()
				return ctx.Err()
			case <-current.done:
				d.clearJob(current)
				if current.err != nil {
					return current.err
				}
			}
		}
	}
}

func (d *Delivery) startJob(parent context.Context, delivery message) *runningJob {
	d.mu.Lock()
	if d.stopping || parent.Err() != nil {
		d.mu.Unlock()
		return nil
	}
	jobCtx, cancel := context.WithCancel(context.WithoutCancel(parent))
	current := &runningJob{done: make(chan struct{}), cancel: cancel}
	d.current = current
	d.mu.Unlock()

	go func() {
		current.err = d.process(jobCtx, delivery)
		close(current.done)
	}()
	return current
}

func (d *Delivery) clearJob(current *runningJob) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.current == current {
		d.current = nil
	}
}

// Shutdown stops intake, drains or cancels the current job, then closes RabbitMQ.
// It is idempotent and every call returns the first shutdown result.
func (d *Delivery) Shutdown(ctx context.Context) error {
	if d == nil {
		return nil
	}
	d.shutdownOnce.Do(func() {
		var errs []error
		if ctx == nil {
			errs = append(errs, errors.New("emotion delivery shutdown context is required"))
			ctx = context.Background()
		}

		d.mu.Lock()
		stopIntake := d.intakeCancel
		d.stopping = true
		current := d.current
		d.mu.Unlock()
		if stopIntake != nil {
			stopIntake()
		}

		forced := false
		if current != nil {
			select {
			case <-current.done:
			default:
				select {
				case <-current.done:
				case <-ctx.Done():
					forced = true
					errs = append(errs, fmt.Errorf(
						"drain emotion job: %w",
						ctx.Err(),
					))
					current.cancel()
					<-current.done
				}
			}
			if current.err != nil &&
				!(forced && (errors.Is(current.err, context.Canceled) ||
					errors.Is(current.err, context.DeadlineExceeded))) {
				errs = append(errs, fmt.Errorf(
					"finish current emotion job: %w",
					current.err,
				))
			}
			d.clearJob(current)
		}

		if err := d.source.close(); err != nil {
			errs = append(errs, fmt.Errorf("close emotion delivery source: %w", err))
		}
		d.shutdownErr = errors.Join(errs...)
	})
	return d.shutdownErr
}

// Close preserves the previous module interface for opt-in contract tests.
func (d *Delivery) Close() error {
	return d.Shutdown(context.Background())
}

func (d *Delivery) process(ctx context.Context, delivery message) error {
	var payload requestPayload
	if err := json.Unmarshal(delivery.body, &payload); err != nil {
		return settleRejected(
			delivery,
			fmt.Errorf("decode emotion request: %w", err),
		)
	}

	_, err := d.job.Process(ctx, EmotionRequest{
		UserID:      payload.UserID,
		ImageBase64: payload.Image,
	})
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("process canceled emotion request: %w", ctxErr)
	}
	if err == nil {
		if ackErr := delivery.acknowledger.Ack(false); ackErr != nil {
			return fmt.Errorf("ack processed emotion request: %w", ackErr)
		}
		return nil
	}

	var jobErr *emotionprocessing.JobError
	if !errors.As(err, &jobErr) {
		return fmt.Errorf("process emotion request: %w", err)
	}

	switch jobErr.Category {
	case emotionprocessing.ErrorCategoryValidation,
		emotionprocessing.ErrorCategoryClassification,
		emotionprocessing.ErrorCategoryPersistence:
		return settleRejected(
			delivery,
			fmt.Errorf("process emotion request: %w", err),
		)
	case emotionprocessing.ErrorCategoryCancellation:
		return fmt.Errorf("process canceled emotion request: %w", err)
	default:
		return fmt.Errorf(
			"process emotion request with unknown error category %q: %w",
			jobErr.Category,
			err,
		)
	}
}

func settleRejected(delivery message, originalErr error) error {
	if err := delivery.acknowledger.Nack(false, false); err != nil {
		return errors.Join(
			originalErr,
			fmt.Errorf("nack rejected emotion request: %w", err),
		)
	}
	return nil
}
