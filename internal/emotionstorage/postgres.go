package emotionstorage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errStoreClosed = errors.New("emotion storage is closed")

type Config struct {
	ConnectionString string
}

type Store struct {
	mu     sync.RWMutex
	pool   database
	closed bool
}

var _ emotionprocessing.EmotionLogStore = (*Store)(nil)

func NewPostgres(ctx context.Context, config Config) (*Store, error) {
	return newPostgres(ctx, config, openPGXPool)
}

func newPostgres(
	ctx context.Context,
	config Config,
	open poolFactory,
) (*Store, error) {
	if ctx == nil {
		return nil, fmt.Errorf("open emotion storage: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("open emotion storage: invalid context: %w", err)
	}
	if strings.TrimSpace(config.ConnectionString) == "" {
		return nil, fmt.Errorf("open emotion storage: empty connection string")
	}

	poolConfig, err := pgxpool.ParseConfig(config.ConnectionString)
	if err != nil {
		return nil, fmt.Errorf("open emotion storage: parse connection string: %w", err)
	}
	tunePool(poolConfig)

	pool, err := open(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("open emotion storage: create pool: %w", err)
	}
	if pool == nil {
		return nil, fmt.Errorf("open emotion storage: pool factory returned nil")
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("open emotion storage: readiness check: %w", err)
	}
	if err := migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("open emotion storage: migrate: %w", err)
	}

	return &Store{pool: pool}, nil
}

func (s *Store) Save(
	ctx context.Context,
	log emotionprocessing.EmotionLog,
) error {
	if ctx == nil {
		return fmt.Errorf("save emotion log: nil context")
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return fmt.Errorf("save emotion log: %w", errStoreClosed)
	}

	err := s.pool.Exec(
		ctx,
		`
		INSERT INTO emotion_logs (
			user_id,
			emotion,
			confidence,
			captured_at
		)
		VALUES ($1, $2, $3, $4)
		`,
		log.UserID,
		log.Emotion,
		log.Confidence,
		log.CapturedAt,
	)
	if err != nil {
		return fmt.Errorf("save emotion log: %w", err)
	}

	return nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	s.closed = true
	s.pool.Close()
	return nil
}

type poolFactory func(
	context.Context,
	*pgxpool.Config,
) (database, error)

type database interface {
	Ping(context.Context) error
	Exec(context.Context, string, ...any) error
	Begin(context.Context) (transaction, error)
	Close()
}

type transaction interface {
	Exec(context.Context, string, ...any) error
	Commit(context.Context) error
	Rollback(context.Context) error
}

type pgxDatabase struct {
	pool *pgxpool.Pool
}

func openPGXPool(
	ctx context.Context,
	config *pgxpool.Config,
) (database, error) {
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	return &pgxDatabase{pool: pool}, nil
}

func tunePool(config *pgxpool.Config) {
	config.MaxConns = 25
	config.MinConns = 5
	config.MaxConnLifetime = time.Hour
	config.MaxConnIdleTime = 30 * time.Minute
	config.HealthCheckPeriod = time.Minute
	config.ConnConfig.ConnectTimeout = 5 * time.Second
}

func (p *pgxDatabase) Ping(ctx context.Context) error {
	return p.pool.Ping(ctx)
}

func (p *pgxDatabase) Exec(
	ctx context.Context,
	query string,
	args ...any,
) error {
	_, err := p.pool.Exec(ctx, query, args...)
	return err
}

func (p *pgxDatabase) Begin(ctx context.Context) (transaction, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return pgxTransaction{tx: tx}, nil
}

func (p *pgxDatabase) Close() {
	p.pool.Close()
}

type pgxTransaction struct {
	tx pgx.Tx
}

func (t pgxTransaction) Exec(
	ctx context.Context,
	query string,
	args ...any,
) error {
	_, err := t.tx.Exec(ctx, query, args...)
	return err
}

func (t pgxTransaction) Commit(ctx context.Context) error {
	return t.tx.Commit(ctx)
}

func (t pgxTransaction) Rollback(ctx context.Context) error {
	return t.tx.Rollback(ctx)
}
