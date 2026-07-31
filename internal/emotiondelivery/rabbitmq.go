package emotiondelivery

import (
	"context"
	"errors"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const queueName = "emotion_requests"

type rabbitMQSource struct {
	connection *amqp.Connection
	channel    *amqp.Channel
}

func NewRabbitMQ(connectionString string, job Job) (*Delivery, error) {
	if connectionString == "" {
		return nil, errors.New("RabbitMQ connection string is required")
	}
	if job == nil {
		return nil, errors.New("emotion delivery job is required")
	}

	connection, err := amqp.Dial(connectionString)
	if err != nil {
		return nil, fmt.Errorf("connect to RabbitMQ: %w", err)
	}

	channel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("open RabbitMQ channel: %w", err)
	}

	rollback := func() {
		_ = channel.Close()
		_ = connection.Close()
	}

	if _, err := channel.QueueDeclare(
		queueName,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		rollback()
		return nil, fmt.Errorf("declare RabbitMQ queue %q: %w", queueName, err)
	}

	if err := channel.Qos(10, 0, false); err != nil {
		rollback()
		return nil, fmt.Errorf("configure RabbitMQ QoS: %w", err)
	}

	return newDelivery(job, &rabbitMQSource{
		connection: connection,
		channel:    channel,
	})
}

func (s *rabbitMQSource) consume(ctx context.Context) (<-chan sourceEvent, error) {
	channelClosed := s.channel.NotifyClose(make(chan *amqp.Error, 1))
	connectionClosed := s.connection.NotifyClose(make(chan *amqp.Error, 1))

	deliveries, err := s.channel.ConsumeWithContext(
		ctx,
		queueName,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("register RabbitMQ consumer: %w", err)
	}

	events := make(chan sourceEvent)
	go forwardRabbitMQEvents(
		ctx,
		events,
		deliveries,
		channelClosed,
		connectionClosed,
	)

	return events, nil
}

func (s *rabbitMQSource) close() error {
	var errs []error

	if s.channel != nil && !s.channel.IsClosed() {
		if err := s.channel.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close RabbitMQ channel: %w", err))
		}
	}
	if s.connection != nil && !s.connection.IsClosed() {
		if err := s.connection.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close RabbitMQ connection: %w", err))
		}
	}

	return errors.Join(errs...)
}

func forwardRabbitMQEvents(
	ctx context.Context,
	events chan<- sourceEvent,
	deliveries <-chan amqp.Delivery,
	channelClosed <-chan *amqp.Error,
	connectionClosed <-chan *amqp.Error,
) {
	defer close(events)

	for {
		select {
		case <-ctx.Done():
			return
		case err, ok := <-channelClosed:
			if ok && err != nil {
				sendSourceError(ctx, events, fmt.Errorf(
					"RabbitMQ channel closed: %w",
					err,
				))
			} else if ctx.Err() == nil {
				sendSourceError(
					ctx,
					events,
					errors.New("RabbitMQ channel closed unexpectedly"),
				)
			}
			return
		case err, ok := <-connectionClosed:
			if ok && err != nil {
				sendSourceError(ctx, events, fmt.Errorf(
					"RabbitMQ connection closed: %w",
					err,
				))
			} else if ctx.Err() == nil {
				sendSourceError(
					ctx,
					events,
					errors.New("RabbitMQ connection closed unexpectedly"),
				)
			}
			return
		case delivery, ok := <-deliveries:
			if !ok {
				if ctx.Err() == nil {
					sendSourceError(
						ctx,
						events,
						rabbitMQStreamError(channelClosed, connectionClosed),
					)
				}
				return
			}

			event := sourceEvent{message: &message{
				body:         delivery.Body,
				acknowledger: delivery,
			}}
			select {
			case events <- event:
			case <-ctx.Done():
				return
			}
		}
	}
}

func rabbitMQStreamError(
	channelClosed <-chan *amqp.Error,
	connectionClosed <-chan *amqp.Error,
) error {
	select {
	case err, ok := <-channelClosed:
		if ok && err != nil {
			return fmt.Errorf("RabbitMQ channel closed: %w", err)
		}
	default:
	}

	select {
	case err, ok := <-connectionClosed:
		if ok && err != nil {
			return fmt.Errorf("RabbitMQ connection closed: %w", err)
		}
	default:
	}

	return errors.New("RabbitMQ delivery stream closed unexpectedly")
}

func sendSourceError(
	ctx context.Context,
	events chan<- sourceEvent,
	err error,
) {
	select {
	case events <- sourceEvent{err: err}:
	case <-ctx.Done():
	}
}
