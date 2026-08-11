package emotionstorage

import (
	"context"
	"errors"
	"fmt"
)

var migrationStatements = []string{
	`CREATE EXTENSION IF NOT EXISTS pgcrypto`,
	`
	CREATE TABLE IF NOT EXISTS users (
		id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		name VARCHAR(255),
		email VARCHAR(255),
		created_at TIMESTAMP,
		updated_at TIMESTAMP
	)
	`,
	`
	CREATE TABLE IF NOT EXISTS emotion_logs (
		id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		user_id UUID,
		emotion VARCHAR(50),
		confidence FLOAT,
		captured_at TIMESTAMP
	)
	`,
	// Converte colunas legadas numéricas/texto para UUID; valores inválidos viram NULL.
	`
	ALTER TABLE emotion_logs
	ALTER COLUMN user_id TYPE UUID USING (
		CASE
			WHEN user_id::text ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
			THEN user_id::text::uuid
			ELSE NULL
		END
	)
	`,
}

func migrate(ctx context.Context, pool database) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	for _, statement := range migrationStatements {
		if err := tx.Exec(ctx, statement); err != nil {
			return rollbackMigration(
				ctx,
				tx,
				fmt.Errorf("execute statement: %w", err),
			)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return rollbackMigration(
			ctx,
			tx,
			fmt.Errorf("commit transaction: %w", err),
		)
	}

	return nil
}

func rollbackMigration(
	ctx context.Context,
	tx transaction,
	migrationErr error,
) error {
	if err := tx.Rollback(ctx); err != nil {
		return errors.Join(
			migrationErr,
			fmt.Errorf("rollback transaction: %w", err),
		)
	}
	return migrationErr
}
