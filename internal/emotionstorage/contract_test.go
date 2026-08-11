package emotionstorage

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
	"github.com/jackc/pgx/v5/pgxpool"
)

const contractPNGBase64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="

func TestPostgresContract(t *testing.T) {
	connectionString := os.Getenv("POSTGRES_TEST_URL")
	if connectionString == "" {
		t.Skip("set POSTGRES_TEST_URL to run the PostgreSQL contract test")
	}

	ctx := context.Background()
	admin, err := pgxpool.New(ctx, connectionString)
	if err != nil {
		t.Fatalf("open independent PostgreSQL pool: %v", err)
	}
	t.Cleanup(admin.Close)

	schema := fmt.Sprintf("emotionstorage_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create test schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(
			context.Background(),
			"DROP SCHEMA "+schema+" CASCADE",
		); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})

	prepareLegacyEmotionLogs(t, ctx, admin, schema)
	moduleConnectionString := connectionStringWithSearchPath(
		t,
		connectionString,
		schema,
	)

	first, err := NewPostgres(
		ctx,
		Config{ConnectionString: moduleConnectionString},
	)
	if err != nil {
		t.Fatalf("first NewPostgres() error = %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}

	store, err := NewPostgres(
		ctx,
		Config{ConnectionString: moduleConnectionString},
	)
	if err != nil {
		t.Fatalf("second NewPostgres() error = %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})

	assertMigratedLegacyTable(t, ctx, admin, schema)
	assertJobPersistsCompleteLog(t, ctx, admin, schema, store)
	assertRealStorageFailureBecomesPersistenceError(
		t,
		ctx,
		admin,
		schema,
		store,
	)
	assertCanceledPersistenceWritesNothing(t, admin, schema, store)
}

func prepareLegacyEmotionLogs(
	t *testing.T,
	ctx context.Context,
	admin *pgxpool.Pool,
	schema string,
) {
	t.Helper()

	query := fmt.Sprintf(`
		CREATE TABLE %s.emotion_logs (
			id BIGSERIAL PRIMARY KEY,
			user_id INTEGER,
			emotion VARCHAR(50),
			confidence FLOAT,
			captured_at TIMESTAMP
		);
		INSERT INTO %s.emotion_logs (
			user_id,
			emotion,
			confidence,
			captured_at
		) VALUES (7, 'neutral', 0.5, '2026-07-30 10:00:00')
	`, schema, schema)
	if _, err := admin.Exec(ctx, query); err != nil {
		t.Fatalf("prepare legacy emotion_logs: %v", err)
	}
}

func assertMigratedLegacyTable(
	t *testing.T,
	ctx context.Context,
	admin *pgxpool.Pool,
	schema string,
) {
	t.Helper()

	var dataType string
	err := admin.QueryRow(
		ctx,
		`
		SELECT data_type
		FROM information_schema.columns
		WHERE table_schema = $1
			AND table_name = 'emotion_logs'
			AND column_name = 'user_id'
		`,
		schema,
	).Scan(&dataType)
	if err != nil {
		t.Fatalf("query migrated user_id type: %v", err)
	}
	if dataType != "uuid" {
		t.Fatalf("emotion_logs.user_id type = %q, want uuid", dataType)
	}

	var legacyRows int
	err = admin.QueryRow(
		ctx,
		fmt.Sprintf(
			"SELECT count(*) FROM %s.emotion_logs WHERE user_id IS NULL",
			schema,
		),
	).Scan(&legacyRows)
	if err != nil {
		t.Fatalf("query preserved legacy row: %v", err)
	}
	if legacyRows != 1 {
		t.Fatalf("preserved legacy rows = %d, want 1", legacyRows)
	}

	var foreignKeys int
	err = admin.QueryRow(
		ctx,
		`
		SELECT count(*)
		FROM information_schema.table_constraints
		WHERE table_schema = $1
			AND table_name = 'emotion_logs'
			AND constraint_type = 'FOREIGN KEY'
		`,
		schema,
	).Scan(&foreignKeys)
	if err != nil {
		t.Fatalf("query emotion_logs foreign keys: %v", err)
	}
	if foreignKeys != 0 {
		t.Fatalf("emotion_logs foreign keys = %d, want 0", foreignKeys)
	}
}

func assertJobPersistsCompleteLog(
	t *testing.T,
	ctx context.Context,
	admin *pgxpool.Pool,
	schema string,
	store *Store,
) {
	t.Helper()

	capturedAt := time.Date(2026, time.July, 31, 15, 45, 0, 0, time.UTC)
	classification := emotionprocessing.Classification{
		Emotion:    emotionprocessing.EmotionHappy,
		Confidence: 0.91,
	}
	job := emotionprocessing.NewJob(
		contractClassifier{classification: classification},
		contractClock{now: capturedAt},
		store,
	)

	got, err := job.Process(
		ctx,
		emotionprocessing.EmotionRequest{
			UserID:      "ffffffff-ffff-4fff-8fff-ffffffffffff",
			ImageBase64: contractPNGBase64,
		},
	)
	if err != nil {
		t.Fatalf("Process() error = %v", err)
	}

	var persisted emotionprocessing.EmotionLog
	err = admin.QueryRow(
		ctx,
		fmt.Sprintf(`
			SELECT user_id, emotion, confidence, captured_at
			FROM %s.emotion_logs
			WHERE user_id = $1
		`, schema),
		got.UserID,
	).Scan(
		&persisted.UserID,
		&persisted.Emotion,
		&persisted.Confidence,
		&persisted.CapturedAt,
	)
	if err != nil {
		t.Fatalf("query persisted EmotionLog: %v", err)
	}
	if persisted != got {
		t.Fatalf("persisted EmotionLog = %#v, want %#v", persisted, got)
	}
}

func assertRealStorageFailureBecomesPersistenceError(
	t *testing.T,
	ctx context.Context,
	admin *pgxpool.Pool,
	schema string,
	store *Store,
) {
	t.Helper()

	constraint := "reject_sad_emotion"
	if _, err := admin.Exec(
		ctx,
		fmt.Sprintf(`
			ALTER TABLE %s.emotion_logs
			ADD CONSTRAINT %s CHECK (emotion <> 'sad')
		`, schema, constraint),
	); err != nil {
		t.Fatalf("add failing storage constraint: %v", err)
	}

	before := emotionLogCount(t, ctx, admin, schema)
	job := emotionprocessing.NewJob(
		contractClassifier{
			classification: emotionprocessing.Classification{
				Emotion:    emotionprocessing.EmotionSad,
				Confidence: 0.8,
			},
		},
		contractClock{now: time.Date(
			2026,
			time.July,
			31,
			16,
			0,
			0,
			0,
			time.UTC,
		)},
		store,
	)

	got, err := job.Process(
		ctx,
		emotionprocessing.EmotionRequest{
			UserID:      "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
			ImageBase64: contractPNGBase64,
		},
	)
	if got != (emotionprocessing.EmotionLog{}) {
		t.Fatalf("Process() result = %#v, want zero EmotionLog", got)
	}
	var jobErr *emotionprocessing.JobError
	if !errors.As(err, &jobErr) {
		t.Fatalf("Process() error = %v, want *JobError", err)
	}
	if jobErr.Category != emotionprocessing.ErrorCategoryPersistence {
		t.Fatalf(
			"JobError category = %q, want %q",
			jobErr.Category,
			emotionprocessing.ErrorCategoryPersistence,
		)
	}
	after := emotionLogCount(t, ctx, admin, schema)
	if after != before {
		t.Fatalf("emotion log count after failed Save = %d, want %d", after, before)
	}
}

func assertCanceledPersistenceWritesNothing(
	t *testing.T,
	admin *pgxpool.Pool,
	schema string,
	store *Store,
) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	before := emotionLogCount(t, context.Background(), admin, schema)
	err := store.Save(ctx, emotionprocessing.EmotionLog{
		UserID:     "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
		Emotion:    emotionprocessing.EmotionHappy,
		Confidence: 0.7,
		CapturedAt: time.Date(2026, time.July, 31, 17, 0, 0, 0, time.UTC),
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Save() error = %v, want context.Canceled cause", err)
	}
	after := emotionLogCount(t, context.Background(), admin, schema)
	if after != before {
		t.Fatalf(
			"emotion log count after canceled Save = %d, want %d",
			after,
			before,
		)
	}
}

func emotionLogCount(
	t *testing.T,
	ctx context.Context,
	admin *pgxpool.Pool,
	schema string,
) int {
	t.Helper()

	var count int
	if err := admin.QueryRow(
		ctx,
		fmt.Sprintf("SELECT count(*) FROM %s.emotion_logs", schema),
	).Scan(&count); err != nil {
		t.Fatalf("query emotion log count: %v", err)
	}
	return count
}

func connectionStringWithSearchPath(
	t *testing.T,
	connectionString string,
	schema string,
) string {
	t.Helper()

	if strings.Contains(connectionString, "://") {
		parsed, err := url.Parse(connectionString)
		if err != nil {
			t.Fatalf("parse POSTGRES_TEST_URL: %v", err)
		}
		query := parsed.Query()
		query.Set("search_path", schema)
		parsed.RawQuery = query.Encode()
		return parsed.String()
	}

	return connectionString + " search_path=" + schema
}

type contractClassifier struct {
	classification emotionprocessing.Classification
}

func (c contractClassifier) Classify(
	context.Context,
	string,
) (emotionprocessing.Classification, error) {
	return c.classification, nil
}

type contractClock struct {
	now time.Time
}

func (c contractClock) Now() time.Time {
	return c.now
}
