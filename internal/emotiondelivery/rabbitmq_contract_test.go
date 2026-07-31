package emotiondelivery

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRabbitMQContract(t *testing.T) {
	connectionString := os.Getenv("RABBITMQ_TEST_URL")
	if connectionString == "" {
		t.Skip("RABBITMQ_TEST_URL is not set")
	}

	publisherConnection, err := amqp.Dial(connectionString)
	if err != nil {
		t.Fatalf("connect independent RabbitMQ publisher: %v", err)
	}
	t.Cleanup(func() {
		_ = publisherConnection.Close()
	})

	publisher, err := publisherConnection.Channel()
	if err != nil {
		t.Fatalf("open independent RabbitMQ publisher channel: %v", err)
	}
	t.Cleanup(func() {
		_ = publisher.Close()
	})

	if _, err := publisher.QueueDeclare(
		queueName,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		t.Fatalf("declare contract queue: %v", err)
	}

	cleanQueue := func(t *testing.T) {
		t.Helper()
		if _, err := publisher.QueuePurge(queueName, false); err != nil {
			t.Fatalf("purge contract queue: %v", err)
		}
	}

	t.Run("success is removed after the job returns", func(t *testing.T) {
		cleanQueue(t)
		t.Cleanup(func() { cleanQueue(t) })

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		started := make(chan struct{})
		release := make(chan struct{})
		job := jobFunc(func(
			context.Context,
			EmotionRequest,
		) (EmotionLog, error) {
			close(started)
			<-release
			cancel()
			return EmotionLog{}, nil
		})
		delivery := newContractDelivery(t, connectionString, job)
		defer func() {
			if err := delivery.Close(); err != nil {
				t.Errorf("Close() error: %v", err)
			}
		}()

		result := runContractDelivery(delivery, ctx)
		publishContractMessage(
			t,
			publisher,
			[]byte(`{"image":"image","user_id":"1"}`),
		)
		waitSignal(t, started, "job to start")

		if _, ok, err := publisher.Get(queueName, true); err != nil {
			t.Fatalf("inspect queue while job runs: %v", err)
		} else if ok {
			t.Fatal("message remained available while its job was running")
		}

		close(release)
		if err := waitResult(t, result); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want context.Canceled", err)
		}
		if err := delivery.Close(); err != nil {
			t.Fatalf("Close() error: %v", err)
		}

		assertQueueEmpty(t, publisher)
	})

	t.Run("malformed JSON is rejected without redelivery", func(t *testing.T) {
		cleanQueue(t)
		t.Cleanup(func() { cleanQueue(t) })

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var jobCalls atomic.Int32
		job := jobFunc(func(
			context.Context,
			EmotionRequest,
		) (EmotionLog, error) {
			jobCalls.Add(1)
			cancel()
			return EmotionLog{}, nil
		})
		delivery := newContractDelivery(t, connectionString, job)
		result := runContractDelivery(delivery, ctx)

		publishContractMessage(t, publisher, []byte(`{"image":`))
		publishContractMessage(
			t,
			publisher,
			[]byte(`{"image":"sentinel","user_id":"2"}`),
		)

		if err := waitResult(t, result); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want context.Canceled", err)
		}
		if err := delivery.Close(); err != nil {
			t.Fatalf("Close() error: %v", err)
		}
		if calls := jobCalls.Load(); calls != 1 {
			t.Fatalf("job calls = %d, want only the sentinel call", calls)
		}
		assertQueueEmpty(t, publisher)
	})

	t.Run("cancellation leaves the in-flight message for redelivery", func(t *testing.T) {
		cleanQueue(t)
		t.Cleanup(func() { cleanQueue(t) })

		ctx, cancel := context.WithCancel(context.Background())
		started := make(chan struct{})
		job := jobFunc(func(
			ctx context.Context,
			_ EmotionRequest,
		) (EmotionLog, error) {
			close(started)
			<-ctx.Done()
			return EmotionLog{}, &emotionprocessing.JobError{
				Category: emotionprocessing.ErrorCategoryCancellation,
				Err:      ctx.Err(),
			}
		})
		delivery := newContractDelivery(t, connectionString, job)
		result := runContractDelivery(delivery, ctx)
		publishContractMessage(
			t,
			publisher,
			[]byte(`{"image":"redeliver","user_id":"3"}`),
		)
		waitSignal(t, started, "job to start")

		cancel()
		if err := waitResult(t, result); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want context.Canceled", err)
		}
		if _, ok, err := publisher.Get(queueName, true); err != nil {
			t.Fatalf("inspect queue before Close: %v", err)
		} else if ok {
			t.Fatal("in-flight message was redelivered before Close")
		}

		if err := delivery.Close(); err != nil {
			t.Fatalf("Close() error: %v", err)
		}

		redelivered := getContractMessage(t, publisher)
		if string(redelivered.Body) != `{"image":"redeliver","user_id":"3"}` {
			t.Fatalf("redelivered body = %q", redelivered.Body)
		}
		if !redelivered.Redelivered {
			t.Fatal("message was not marked as redelivered")
		}
	})
}

func newContractDelivery(
	t *testing.T,
	connectionString string,
	job Job,
) *Delivery {
	t.Helper()

	delivery, err := NewRabbitMQ(connectionString, job)
	if err != nil {
		t.Fatalf("NewRabbitMQ() error: %v", err)
	}
	return delivery
}

func runContractDelivery(
	delivery *Delivery,
	ctx context.Context,
) <-chan error {
	result := make(chan error, 1)
	go func() {
		result <- delivery.Run(ctx)
	}()
	return result
}

func publishContractMessage(
	t *testing.T,
	publisher *amqp.Channel,
	body []byte,
) {
	t.Helper()

	if err := publisher.PublishWithContext(
		context.Background(),
		"",
		queueName,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			Body:        body,
		},
	); err != nil {
		t.Fatalf("publish contract message: %v", err)
	}
}

func assertQueueEmpty(t *testing.T, publisher *amqp.Channel) {
	t.Helper()

	if delivery, ok, err := publisher.Get(queueName, true); err != nil {
		t.Fatalf("inspect contract queue: %v", err)
	} else if ok {
		t.Fatalf("unexpected queued message: %q", delivery.Body)
	}
}

func getContractMessage(t *testing.T, publisher *amqp.Channel) amqp.Delivery {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		delivery, ok, err := publisher.Get(queueName, true)
		if err != nil {
			t.Fatalf("get redelivered message: %v", err)
		}
		if ok {
			return delivery
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("timed out waiting for redelivered message")
	return amqp.Delivery{}
}

func waitSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()

	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func waitResult(t *testing.T, result <-chan error) error {
	t.Helper()

	select {
	case err := <-result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Run")
		return nil
	}
}
