package emotionstorage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
	"github.com/jackc/pgx/v5/pgxpool"
)

const testConnectionString = "postgres://user:password@localhost/database"

func TestNewPostgresRejectsInvalidInputBeforeOpeningPool(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name   string
		ctx    context.Context
		config Config
		cause  error
	}{
		{
			name:   "nil context",
			ctx:    nil,
			config: Config{ConnectionString: testConnectionString},
		},
		{
			name:   "canceled context",
			ctx:    canceledCtx,
			config: Config{ConnectionString: testConnectionString},
			cause:  context.Canceled,
		},
		{
			name:   "empty connection string",
			ctx:    context.Background(),
			config: Config{},
		},
		{
			name: "malformed connection string",
			ctx:  context.Background(),
			config: Config{
				ConnectionString: "postgres://user:%gh@localhost/database",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			openCalls := 0
			_, err := newPostgres(
				tt.ctx,
				tt.config,
				func(
					context.Context,
					*pgxpool.Config,
				) (database, error) {
					openCalls++
					return nil, errors.New("must not be called")
				},
			)
			if err == nil {
				t.Fatal("newPostgres() error = nil, want error")
			}
			if tt.cause != nil && !errors.Is(err, tt.cause) {
				t.Fatalf("newPostgres() error = %v, want cause %v", err, tt.cause)
			}
			if openCalls != 0 {
				t.Fatalf("pool factory calls = %d, want 0", openCalls)
			}
		})
	}
}

func TestNewPostgresPropagatesContextAndTunesPool(t *testing.T) {
	ctx := context.WithValue(context.Background(), contextKey{}, "request")
	tx := &fakeTransaction{execErrAt: -1}
	pool := &fakeDatabase{tx: tx}
	var factoryContext context.Context

	store, err := newPostgres(
		ctx,
		Config{ConnectionString: testConnectionString},
		func(
			gotCtx context.Context,
			config *pgxpool.Config,
		) (database, error) {
			factoryContext = gotCtx
			assertPoolTuning(t, config)
			return pool, nil
		},
	)
	if err != nil {
		t.Fatalf("newPostgres() error = %v", err)
	}

	log := emotionprocessing.EmotionLog{
		UserID:     "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
		Emotion:    emotionprocessing.EmotionHappy,
		Confidence: 0.75,
		CapturedAt: time.Date(2026, time.July, 31, 12, 0, 0, 0, time.UTC),
	}
	if err := store.Save(ctx, log); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	if factoryContext != ctx {
		t.Fatal("pool factory did not receive the caller context")
	}
	assertSameContexts(t, pool.contexts, ctx)
	assertSameContexts(t, tx.contexts, ctx)
}

func TestNewPostgresClosesPoolAfterReadinessOrMigrationFailure(t *testing.T) {
	readinessErr := errors.New("readiness failed")
	migrationErr := errors.New("migration failed")

	tests := []struct {
		name  string
		pool  *fakeDatabase
		cause error
	}{
		{
			name:  "readiness",
			pool:  &fakeDatabase{pingErr: readinessErr},
			cause: readinessErr,
		},
		{
			name: "migration",
			pool: &fakeDatabase{
				tx: &fakeTransaction{
					execErrAt: 1,
					execErr:   migrationErr,
				},
			},
			cause: migrationErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newPostgres(
				context.Background(),
				Config{ConnectionString: testConnectionString},
				func(
					context.Context,
					*pgxpool.Config,
				) (database, error) {
					return tt.pool, nil
				},
			)
			if !errors.Is(err, tt.cause) {
				t.Fatalf("newPostgres() error = %v, want cause %v", err, tt.cause)
			}
			if tt.pool.closeCalls != 1 {
				t.Fatalf("Close() calls = %d, want 1", tt.pool.closeCalls)
			}
			if tt.name == "migration" && tt.pool.tx.rollbackCalls != 1 {
				t.Fatalf(
					"Rollback() calls = %d, want 1",
					tt.pool.tx.rollbackCalls,
				)
			}
		})
	}
}

func TestSavePreservesCancellation(t *testing.T) {
	pool := &fakeDatabase{
		tx:      &fakeTransaction{execErrAt: -1},
		execErr: context.Canceled,
	}
	store := openTestStore(t, pool)

	err := store.Save(
		context.Background(),
		emotionprocessing.EmotionLog{},
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Save() error = %v, want context.Canceled cause", err)
	}
}

func TestCloseIsIdempotentAndPreventsFurtherSaves(t *testing.T) {
	pool := &fakeDatabase{tx: &fakeTransaction{execErrAt: -1}}
	store := openTestStore(t, pool)

	if err := store.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if pool.closeCalls != 1 {
		t.Fatalf("underlying Close() calls = %d, want 1", pool.closeCalls)
	}

	err := store.Save(
		context.Background(),
		emotionprocessing.EmotionLog{},
	)
	if !errors.Is(err, errStoreClosed) {
		t.Fatalf("Save() error = %v, want closed store error", err)
	}
	if pool.execCalls != 0 {
		t.Fatalf("database Exec() calls = %d, want 0", pool.execCalls)
	}
}

func TestCloseWaitsForSaveInProgress(t *testing.T) {
	saveStarted := make(chan struct{})
	releaseSave := make(chan struct{})
	poolClosed := make(chan struct{})
	pool := &fakeDatabase{
		tx: &fakeTransaction{execErrAt: -1},
		execFunc: func(context.Context, string, ...any) error {
			close(saveStarted)
			<-releaseSave
			return nil
		},
		closeFunc: func() {
			close(poolClosed)
		},
	}
	store := openTestStore(t, pool)

	saveDone := make(chan error, 1)
	go func() {
		saveDone <- store.Save(
			context.Background(),
			emotionprocessing.EmotionLog{},
		)
	}()
	<-saveStarted

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- store.Close()
	}()

	select {
	case <-poolClosed:
		t.Fatal("Close() closed the pool while Save() was in progress")
	case <-time.After(25 * time.Millisecond):
	}

	close(releaseSave)
	if err := <-saveDone; err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	select {
	case <-poolClosed:
	default:
		t.Fatal("Close() did not close the pool after Save() completed")
	}
}

func openTestStore(t *testing.T, pool *fakeDatabase) *Store {
	t.Helper()

	store, err := newPostgres(
		context.Background(),
		Config{ConnectionString: testConnectionString},
		func(context.Context, *pgxpool.Config) (database, error) {
			return pool, nil
		},
	)
	if err != nil {
		t.Fatalf("newPostgres() error = %v", err)
	}
	return store
}

func assertPoolTuning(t *testing.T, config *pgxpool.Config) {
	t.Helper()

	if config.MaxConns != 25 ||
		config.MinConns != 5 ||
		config.MaxConnLifetime != time.Hour ||
		config.MaxConnIdleTime != 30*time.Minute ||
		config.HealthCheckPeriod != time.Minute ||
		config.ConnConfig.ConnectTimeout != 5*time.Second {
		t.Fatalf("pool tuning = %#v, want legacy tuning", config)
	}
}

func assertSameContexts(
	t *testing.T,
	contexts []context.Context,
	want context.Context,
) {
	t.Helper()

	if len(contexts) == 0 {
		t.Fatal("received no contexts")
	}
	for index, got := range contexts {
		if got != want {
			t.Fatalf("context[%d] differs from caller context", index)
		}
	}
}

type contextKey struct{}

type fakeDatabase struct {
	mu         sync.Mutex
	tx         *fakeTransaction
	pingErr    error
	execErr    error
	execFunc   func(context.Context, string, ...any) error
	closeFunc  func()
	contexts   []context.Context
	execCalls  int
	closeCalls int
}

func (d *fakeDatabase) Ping(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.contexts = append(d.contexts, ctx)
	return d.pingErr
}

func (d *fakeDatabase) Exec(
	ctx context.Context,
	query string,
	args ...any,
) error {
	d.mu.Lock()
	d.contexts = append(d.contexts, ctx)
	d.execCalls++
	execFunc := d.execFunc
	execErr := d.execErr
	d.mu.Unlock()

	if execFunc != nil {
		return execFunc(ctx, query, args...)
	}
	return execErr
}

func (d *fakeDatabase) Begin(ctx context.Context) (transaction, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.contexts = append(d.contexts, ctx)
	if d.tx == nil {
		d.tx = &fakeTransaction{execErrAt: -1}
	}
	return d.tx, nil
}

func (d *fakeDatabase) Close() {
	d.mu.Lock()
	d.closeCalls++
	closeFunc := d.closeFunc
	d.mu.Unlock()
	if closeFunc != nil {
		closeFunc()
	}
}

type fakeTransaction struct {
	mu            sync.Mutex
	execErrAt     int
	execErr       error
	execCalls     int
	commitCalls   int
	rollbackCalls int
	contexts      []context.Context
}

func (t *fakeTransaction) Exec(
	ctx context.Context,
	_ string,
	_ ...any,
) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.contexts = append(t.contexts, ctx)
	call := t.execCalls
	t.execCalls++
	if call == t.execErrAt {
		return t.execErr
	}
	return nil
}

func (t *fakeTransaction) Commit(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.contexts = append(t.contexts, ctx)
	t.commitCalls++
	return nil
}

func (t *fakeTransaction) Rollback(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.contexts = append(t.contexts, ctx)
	t.rollbackCalls++
	return nil
}
