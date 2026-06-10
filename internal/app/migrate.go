package app

import (
	"context"
	"embed"
	"errors"
	"fmt"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jmoiron/sqlx"
	"go.uber.org/zap"
)

const migrationsPath = "migrations"

//go:embed  migrations/*.sql
var fs embed.FS

func (a *app) startMigrate(ctx context.Context, migratePath string, dbName string, db *sqlx.DB) error {
	a.logger.Info("start migrate")
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("app.startMigrate: db connection not alive: %w", err)
	}

	driver, err := postgres.WithInstance(db.DB,
		&postgres.Config{
			DatabaseName: dbName,
			SchemaName:   "public",
		},
	)
	if err != nil {
		return fmt.Errorf("app.startMigrate: db migration database driver error: %w", err)
	}

	source, err := iofs.New(fs, migratePath)
	if err != nil {
		return fmt.Errorf("app.startMigrate: db migration source driver error: %w", err)
	}

	instance, err := migrate.NewWithInstance("fs", source, dbName, driver)
	if err != nil {
		return fmt.Errorf("app.startMigrate: db migration instance error: %w", err)
	}

	if err := instance.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		// rollback
		if downErr := instance.Down(); downErr != nil {
			err = errors.Join(err, fmt.Errorf("db migration down error: %w", downErr))
		}
		return fmt.Errorf("db migration up error: %w", err)
	}

	version, b, verErr := instance.Version()
	if verErr != nil {
		a.logger.Warn("get db migration version error", zap.Error(verErr))
	} else {
		a.logger.Info("migration finished", zap.Uint("version", version), zap.Bool("dirty", b))
	}

	return nil

}
