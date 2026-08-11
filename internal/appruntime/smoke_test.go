package appruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/config"
	"github.com/GuiCezaF/queue-processor/internal/emotiondelivery"
	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
	"github.com/GuiCezaF/queue-processor/internal/emotionstorage"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	smokeQueue = "emotion_requests"
	smokePNG   = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)

func TestRuntimeSmoke(t *testing.T) {
	rabbitURL := strings.TrimSpace(os.Getenv("RABBITMQ_TEST_URL"))
	postgresURL := strings.TrimSpace(os.Getenv("POSTGRES_TEST_URL"))
	if rabbitURL == "" && postgresURL == "" {
		t.Skip("set RABBITMQ_TEST_URL and POSTGRES_TEST_URL to run the runtime smoke test")
	}
	if rabbitURL == "" || postgresURL == "" {
		t.Fatal("RABBITMQ_TEST_URL and POSTGRES_TEST_URL must either both be set or both be absent")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	admin, err := pgxpool.New(ctx, postgresURL)
	if err != nil {
		t.Fatalf("open independent PostgreSQL pool: %v", err)
	}
	t.Cleanup(admin.Close)

	connection, err := amqp.Dial(rabbitURL)
	if err != nil {
		t.Fatalf("open independent RabbitMQ connection: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	publisher, err := connection.Channel()
	if err != nil {
		t.Fatalf("open independent RabbitMQ channel: %v", err)
	}
	t.Cleanup(func() { _ = publisher.Close() })
	if _, err := publisher.QueueDeclare(smokeQueue, true, false, false, false, nil); err != nil {
		t.Fatalf("declare smoke queue: %v", err)
	}
	purgeSmokeQueue(t, publisher)
	t.Cleanup(func() { purgeSmokeQueue(t, publisher) })

	t.Run("persistence completes before acknowledgement", func(t *testing.T) {
		purgeSmokeQueue(t, publisher)
		schema, connectionString := createSmokeSchema(t, ctx, admin, postgresURL)
		persisted := make(chan struct{})
		release := make(chan struct{})
		returned := make(chan struct{})
		var once sync.Once

		storeFactory := func(ctx context.Context, cfg config.Config) (storage, error) {
			store, err := emotionstorage.NewPostgres(ctx, emotionstorage.Config{
				ConnectionString: cfg.PostgresConn,
			})
			if err != nil {
				return nil, err
			}
			return &smokeStore{
				storage: store,
				afterSave: func(emotionprocessing.EmotionLog) {
					once.Do(func() {
						close(persisted)
						<-release
						close(returned)
					})
				},
			}, nil
		}

		fixedTime := time.Date(2026, time.July, 31, 12, 30, 0, 0, time.UTC)
		runtimeCancel, result := startSmokeRuntime(
			t,
			rabbitURL,
			connectionString,
			storeFactory,
			fixedTime,
		)
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
		publishSmokeRequest(t, publisher, "11111111-1111-4111-8111-111111111111", smokePNG)
		waitSmokeSignal(t, persisted, "real PostgreSQL Save")

		want := emotionprocessing.EmotionLog{
			UserID:     "11111111-1111-4111-8111-111111111111",
			Emotion:    emotionprocessing.EmotionHappy,
			Confidence: 0.875,
			CapturedAt: fixedTime,
		}
		if got := readSmokeLog(t, ctx, admin, schema, "11111111-1111-4111-8111-111111111111"); got != want {
			t.Fatalf("persisted log before job return = %#v, want %#v", got, want)
		}
		select {
		case err := <-result:
			t.Fatalf("runtime returned while storage wrapper was blocked: %v", err)
		default:
		}

		releaseOnce.Do(func() { close(release) })
		waitSmokeSignal(t, returned, "storage wrapper return")
		runtimeCancel()
		waitSmokeRuntime(t, result)
		assertSmokeQueueEmpty(t, publisher)
	})

	t.Run("invalid request is rejected without requeue and sentinel continues", func(t *testing.T) {
		purgeSmokeQueue(t, publisher)
		schema, connectionString := createSmokeSchema(t, ctx, admin, postgresURL)
		saved := make(chan emotionprocessing.EmotionLog, 1)
		var classifications atomic.Int32

		storeFactory := func(ctx context.Context, cfg config.Config) (storage, error) {
			store, err := emotionstorage.NewPostgres(ctx, emotionstorage.Config{
				ConnectionString: cfg.PostgresConn,
			})
			if err != nil {
				return nil, err
			}
			return &smokeStore{
				storage:   store,
				afterSave: func(log emotionprocessing.EmotionLog) { saved <- log },
			}, nil
		}

		fixedTime := time.Date(2026, time.July, 31, 13, 45, 0, 0, time.UTC)
		runtimeCancel, result := startSmokeRuntimeWithClassifier(
			t,
			rabbitURL,
			connectionString,
			storeFactory,
			fixedTime,
			&smokeClassifier{calls: &classifications},
		)
		publishSmokeRequest(t, publisher, "not-a-uuid", smokePNG)
		publishSmokeRequest(t, publisher, "22222222-2222-4222-8222-222222222222", smokePNG)

		select {
		case log := <-saved:
			if log.UserID != "22222222-2222-4222-8222-222222222222" {
				t.Fatalf("saved sentinel user ID = %q, want 22222222-2222-4222-8222-222222222222", log.UserID)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for sentinel persistence")
		}
		runtimeCancel()
		waitSmokeRuntime(t, result)

		if got := countSmokeLogs(t, ctx, admin, schema); got != 1 {
			t.Fatalf("stored logs = %d, want only the sentinel", got)
		}
		if got := classifications.Load(); got != 1 {
			t.Fatalf("classification calls = %d, want only the sentinel", got)
		}
		if got := readSmokeLog(t, ctx, admin, schema, "22222222-2222-4222-8222-222222222222"); got.CapturedAt != fixedTime {
			t.Fatalf("sentinel captured_at = %v, want %v", got.CapturedAt, fixedTime)
		}
		assertSmokeQueueEmpty(t, publisher)
	})
}

type smokeStore struct {
	storage   storage
	afterSave func(emotionprocessing.EmotionLog)
}

func (s *smokeStore) Save(ctx context.Context, log emotionprocessing.EmotionLog) error {
	if err := s.storage.Save(ctx, log); err != nil {
		return err
	}
	s.afterSave(log)
	return nil
}

func (s *smokeStore) Close() error { return s.storage.Close() }

type smokeClassifier struct {
	calls *atomic.Int32
}

func (c *smokeClassifier) Classify(
	context.Context,
	string,
) (emotionprocessing.Classification, error) {
	if c.calls != nil {
		c.calls.Add(1)
	}
	return emotionprocessing.Classification{
		Emotion:    emotionprocessing.EmotionHappy,
		Confidence: 0.875,
	}, nil
}

func (*smokeClassifier) Close() error { return nil }

type smokeHTTP struct {
	started chan struct{}
}

func (h *smokeHTTP) Run(ctx context.Context) error {
	close(h.started)
	<-ctx.Done()
	return ctx.Err()
}

func (*smokeHTTP) Shutdown(ctx context.Context) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("runtime did not supply the HTTP shutdown deadline")
	}
	return ctx.Err()
}

func startSmokeRuntime(
	t *testing.T,
	rabbitURL string,
	postgresURL string,
	storeFactory func(context.Context, config.Config) (storage, error),
	now time.Time,
) (context.CancelFunc, <-chan error) {
	t.Helper()
	return startSmokeRuntimeWithClassifier(
		t,
		rabbitURL,
		postgresURL,
		storeFactory,
		now,
		&smokeClassifier{},
	)
}

func startSmokeRuntimeWithClassifier(
	t *testing.T,
	rabbitURL string,
	postgresURL string,
	storeFactory func(context.Context, config.Config) (storage, error),
	now time.Time,
	model classifier,
) (context.CancelFunc, <-chan error) {
	t.Helper()
	artifactDir := t.TempDir()
	modelPath := filepath.Join(artifactDir, "model.onnx")
	runtimePath := filepath.Join(artifactDir, "runtime.so")
	for _, path := range []string{modelPath, runtimePath} {
		if err := os.WriteFile(path, []byte("smoke artifact"), 0o600); err != nil {
			t.Fatalf("write validation artifact: %v", err)
		}
	}

	http := &smokeHTTP{started: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	result := make(chan error, 1)
	go func() {
		result <- run(ctx, config.Config{
			HTTPAddr:           ":8080",
			RabbitMQConn:       rabbitURL,
			PostgresConn:       postgresURL,
			ModelPath:          modelPath,
			RuntimeLibraryPath: runtimePath,
		}, factories{
			storage:    storeFactory,
			classifier: func(config.Config) (classifier, error) { return model, nil },
			delivery: func(connectionString string, job emotiondelivery.Job) (managedRunner, error) {
				return emotiondelivery.NewRabbitMQ(connectionString, job)
			},
			http:  func(string) (managedRunner, error) { return http, nil },
			clock: smokeClock{now: now},
		})
	}()
	waitSmokeSignal(t, http.started, "runtime startup")
	return cancel, result
}

type smokeClock struct{ now time.Time }

func (c smokeClock) Now() time.Time { return c.now }

func createSmokeSchema(
	t *testing.T,
	ctx context.Context,
	admin *pgxpool.Pool,
	connectionString string,
) (string, string) {
	t.Helper()
	schema := fmt.Sprintf("appruntime_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create smoke schema: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanupCtx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop smoke schema: %v", err)
		}
	})
	return schema, smokeSearchPath(t, connectionString, schema)
}

func smokeSearchPath(t *testing.T, connectionString, schema string) string {
	t.Helper()
	if !strings.Contains(connectionString, "://") {
		return connectionString + " search_path=" + schema
	}
	parsed, err := url.Parse(connectionString)
	if err != nil {
		t.Fatalf("parse POSTGRES_TEST_URL: %v", err)
	}
	query := parsed.Query()
	query.Set("search_path", schema)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func publishSmokeRequest(t *testing.T, publisher *amqp.Channel, userID, image string) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"user_id": userID, "image": image})
	if err != nil {
		t.Fatalf("encode smoke request: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := publisher.PublishWithContext(ctx, "", smokeQueue, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        body,
	}); err != nil {
		t.Fatalf("publish smoke request: %v", err)
	}
}

func readSmokeLog(
	t *testing.T,
	ctx context.Context,
	admin *pgxpool.Pool,
	schema string,
	userID string,
) emotionprocessing.EmotionLog {
	t.Helper()
	var log emotionprocessing.EmotionLog
	err := admin.QueryRow(ctx, fmt.Sprintf(`
		SELECT user_id, emotion, confidence, captured_at
		FROM %s.emotion_logs
		WHERE user_id = $1
	`, schema), userID).Scan(
		&log.UserID,
		&log.Emotion,
		&log.Confidence,
		&log.CapturedAt,
	)
	if err != nil {
		t.Fatalf("read smoke emotion log: %v", err)
	}
	return log
}

func countSmokeLogs(t *testing.T, ctx context.Context, admin *pgxpool.Pool, schema string) int {
	t.Helper()
	var count int
	if err := admin.QueryRow(ctx, "SELECT count(*) FROM "+schema+".emotion_logs").Scan(&count); err != nil {
		t.Fatalf("count smoke emotion logs: %v", err)
	}
	return count
}

func purgeSmokeQueue(t *testing.T, publisher *amqp.Channel) {
	t.Helper()
	if _, err := publisher.QueuePurge(smokeQueue, false); err != nil {
		t.Fatalf("purge smoke queue: %v", err)
	}
}

func assertSmokeQueueEmpty(t *testing.T, publisher *amqp.Channel) {
	t.Helper()
	if delivery, ok, err := publisher.Get(smokeQueue, true); err != nil {
		t.Fatalf("inspect smoke queue: %v", err)
	} else if ok {
		t.Fatalf("unexpected queued message after shutdown: %q", delivery.Body)
	}
}

func waitSmokeSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func waitSmokeRuntime(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("runtime shutdown error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for runtime shutdown")
	}
}
