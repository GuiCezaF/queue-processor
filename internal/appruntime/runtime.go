package appruntime

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/config"
	"github.com/GuiCezaF/queue-processor/internal/emotionclassification"
	"github.com/GuiCezaF/queue-processor/internal/emotiondelivery"
	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
	"github.com/GuiCezaF/queue-processor/internal/emotionstorage"
	"github.com/GuiCezaF/queue-processor/internal/httpserver"
)

const shutdownWindow = 10 * time.Second

type runner interface {
	Run(context.Context) error
}

type managedRunner interface {
	runner
	Shutdown(context.Context) error
}

type storage interface {
	emotionprocessing.EmotionLogStore
	Close() error
}

type classifier interface {
	emotionprocessing.Classifier
	Close() error
}

type factories struct {
	storage    func(context.Context, config.Config) (storage, error)
	classifier func(config.Config) (classifier, error)
	delivery   func(string, emotiondelivery.Job) (managedRunner, error)
	http       func(string) (managedRunner, error)
	clock      emotionprocessing.Clock
}

type resources struct {
	storage    storage
	classifier classifier
	delivery   managedRunner
	http       managedRunner
}

// Run owns construction, concurrent execution and ordered shutdown.
func Run(ctx context.Context, cfg config.Config) error {
	return run(ctx, cfg, productionFactories())
}

func productionFactories() factories {
	return factories{
		storage: func(ctx context.Context, cfg config.Config) (storage, error) {
			return emotionstorage.NewPostgres(ctx, emotionstorage.Config{
				ConnectionString: cfg.PostgresConn,
			})
		},
		classifier: func(cfg config.Config) (classifier, error) {
			return emotionclassification.New(emotionclassification.Config{
				ModelPath:          cfg.ModelPath,
				RuntimeLibraryPath: cfg.RuntimeLibraryPath,
			})
		},
		delivery: func(
			connectionString string,
			job emotiondelivery.Job,
		) (managedRunner, error) {
			return emotiondelivery.NewRabbitMQ(connectionString, job)
		},
		http: func(addr string) (managedRunner, error) {
			return httpserver.New(addr), nil
		},
		clock: realClock{},
	}
}

func run(ctx context.Context, cfg config.Config, factories factories) error {
	if err := config.Validate(cfg); err != nil {
		return fmt.Errorf("validate runtime configuration: %w", err)
	}
	if ctx == nil {
		return errors.New("application runtime context is required")
	}
	if ctx.Err() != nil {
		return nil
	}
	if err := validateFactories(factories); err != nil {
		return err
	}

	resources, err := build(ctx, cfg, factories)
	if err != nil {
		return err
	}
	return execute(ctx, resources)
}

func validateFactories(f factories) error {
	if f.storage == nil || f.classifier == nil || f.delivery == nil ||
		f.http == nil || f.clock == nil {
		return errors.New("application runtime factories are incomplete")
	}
	return nil
}

func build(
	ctx context.Context,
	cfg config.Config,
	factories factories,
) (resources, error) {
	var acquired resources
	var rollback []func(context.Context) error

	store, err := factories.storage(ctx, cfg)
	if err != nil {
		return resources{}, startupFailure(ctx,
			fmt.Errorf("construct PostgreSQL storage: %w", err),
			rollback,
		)
	}
	if store == nil {
		return resources{}, errors.New(
			"construct PostgreSQL storage: factory returned nil",
		)
	}
	acquired.storage = store
	rollback = append(rollback, func(context.Context) error {
		return wrapClose("rollback PostgreSQL storage", store.Close())
	})

	model, err := factories.classifier(cfg)
	if err != nil {
		return resources{}, startupFailure(ctx,
			fmt.Errorf("construct ONNX classifier: %w", err),
			rollback,
		)
	}
	if model == nil {
		return resources{}, startupFailure(ctx,
			errors.New("construct ONNX classifier: factory returned nil"),
			rollback,
		)
	}
	acquired.classifier = model
	rollback = append(rollback, func(context.Context) error {
		return wrapClose("rollback ONNX classifier", model.Close())
	})

	job := emotionprocessing.NewJob(model, factories.clock, store)
	delivery, err := factories.delivery(cfg.RabbitMQConn, job)
	if err != nil {
		return resources{}, startupFailure(ctx,
			fmt.Errorf("construct RabbitMQ delivery: %w", err),
			rollback,
		)
	}
	if delivery == nil {
		return resources{}, startupFailure(ctx,
			errors.New("construct RabbitMQ delivery: factory returned nil"),
			rollback,
		)
	}
	acquired.delivery = delivery
	rollback = append(rollback, func(ctx context.Context) error {
		return wrapClose("rollback RabbitMQ delivery", delivery.Shutdown(ctx))
	})

	http, err := factories.http(cfg.HTTPAddr)
	if err != nil {
		return resources{}, startupFailure(ctx,
			fmt.Errorf("construct HTTP server: %w", err),
			rollback,
		)
	}
	if http == nil {
		return resources{}, startupFailure(ctx,
			errors.New("construct HTTP server: factory returned nil"),
			rollback,
		)
	}
	acquired.http = http
	return acquired, nil
}

func startupFailure(
	parent context.Context,
	cause error,
	rollback []func(context.Context) error,
) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownWindow)
	defer cancel()

	var errs []error
	if parent.Err() == nil || !errors.Is(cause, parent.Err()) {
		errs = append(errs, cause)
	}
	for index := len(rollback) - 1; index >= 0; index-- {
		if err := rollback[index](shutdownCtx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type runnerResult struct {
	name string
	err  error
}

func execute(parent context.Context, acquired resources) error {
	runCtx, cancelRun := context.WithCancel(parent)
	results := make(chan runnerResult, 2)
	go func() {
		results <- runnerResult{name: "HTTP", err: acquired.http.Run(runCtx)}
	}()
	go func() {
		results <- runnerResult{
			name: "RabbitMQ delivery",
			err:  acquired.delivery.Run(runCtx),
		}
	}()

	var errs []error
	remaining := 2
	select {
	case result := <-results:
		remaining--
		if result.err == nil {
			if parent.Err() == nil {
				errs = append(errs, fmt.Errorf("%s stopped unexpectedly", result.name))
			}
		} else if !expectedCancellation(result.err, parent, runCtx) {
			errs = append(errs, fmt.Errorf("run %s: %w", result.name, result.err))
		}
	case <-parent.Done():
	}
	cancelRun()

	shutdownCtx, cancelShutdown := context.WithTimeout(
		context.Background(),
		shutdownWindow,
	)
	defer cancelShutdown()

	// The child cancellation above is the single intake-stop trigger.
	if err := acquired.http.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("shutdown HTTP: %w", err))
	}
	if err := acquired.delivery.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("shutdown RabbitMQ delivery: %w", err))
	}
	if err := acquired.classifier.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close ONNX classifier: %w", err))
	}
	if err := acquired.storage.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close PostgreSQL storage: %w", err))
	}

	for range remaining {
		result := <-results
		if result.err != nil &&
			!expectedCancellation(result.err, parent, runCtx) {
			errs = append(errs, fmt.Errorf("run %s: %w", result.name, result.err))
		}
	}
	return errors.Join(errs...)
}

func expectedCancellation(
	err error,
	parent context.Context,
	runCtx context.Context,
) bool {
	if !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return parent.Err() != nil || runCtx.Err() != nil
}

func wrapClose(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", operation, err)
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now()
}
