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

	closeOnce sync.Once
	closeErr  error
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

	runCtx, stop := context.WithCancel(ctx)
	defer stop()

	events, err := d.source.consume(runCtx)
	if err != nil {
		return fmt.Errorf("start consuming emotion requests: %w", err)
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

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

			// Cancellation wins before a job starts. A message already handed to
			// the consumer remains unsettled and is redelivered after Close.
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := d.process(ctx, *event.message); err != nil {
				return err
			}
		}
	}
}

func (d *Delivery) Close() error {
	if d == nil {
		return nil
	}

	d.closeOnce.Do(func() {
		d.closeErr = d.source.close()
	})

	return d.closeErr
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
