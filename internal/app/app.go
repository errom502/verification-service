package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/errom502/verification-service/cmd/config"
	grpcApi "github.com/errom502/verification-service/internal/api/grpc"
	natsBroker "github.com/errom502/verification-service/internal/infrastructure/nats"
	"github.com/errom502/verification-service/internal/repository"
	"github.com/errom502/verification-service/internal/source/pgsql"
	redisSource "github.com/errom502/verification-service/internal/source/redis"
	"github.com/errom502/verification-service/internal/tools"
	"github.com/errom502/verification-service/internal/usecase"

	"github.com/jmoiron/sqlx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

type Environment string

func (e Environment) String() string {
	return (string)(e)
}

const (
	EnvironmentDevelop Environment = "develop"
	EnvironmentTest    Environment = "test"
	EnvironmentProd    Environment = "prod"
)

var (
	// ErrAppStartup возвращается, если произошла ошибка при старте приложения.
	ErrAppStartup = errors.New("Application startup error")
	// ErrAppShutdownNormal возвращается, если приложение остановлено.
	ErrAppShutdownNormal = errors.New("Application is shutdown")
	// ErrAppShutdownWithError возвращается, если приложение остановлено с ошибкой.
	ErrAppShutdownWithError = errors.New("Application is shutdown with error")
)

type AppInfo struct {
	Name      string
	Instance  Environment
	BuildTime string
	Commit    string
	Release   string
}

var ApplicationInfo *AppInfo

type app struct {
	config            *config.Config
	serviceHTTPServer Server
	grpcServer        Server
	dbConn            *sqlx.DB
	redisConn         *redis.Client
	natsConn          *nats.Conn
	natsJetStream     jetstream.JetStream
	stop              context.CancelFunc
	logger            tools.Logger
}

func NewApp(cfg *config.Config, appInfo *AppInfo, logger tools.Logger) *app {
	ApplicationInfo = appInfo
	return &app{
		config: cfg,
		logger: logger,
	}
}

func (a *app) Run(c context.Context) error {
	ctx, cancel := context.WithCancel(c)
	a.stop = cancel

	// AfterFunc-функция при завершении контекста для graceful shutdown
	context.AfterFunc(ctx, func() {
		defer func() {
			if e := recover(); e != nil {
				a.logger.Error("panic: context after-func: %w", zap.Error(fmt.Errorf("%s", e)))
			}
		}()
		err := a.GracefulShutdown(ctx)
		if err != nil {
			a.logger.Error("graceful shutdown error", zap.Error(err))
		}
	})

	switch a.config.Environment {
	case "prod":
		ApplicationInfo.Instance = EnvironmentProd
	case "test":
		ApplicationInfo.Instance = EnvironmentTest
	case "develop":
		fallthrough
	default:
		ApplicationInfo.Instance = EnvironmentDevelop
	}

	// Инициализация подключения к бд

	if err := a.initDb(ctx); err != nil {
		a.logger.Error(
			"app.Run: failed to init Db",
			zap.Error(err),
		)
		return ErrAppStartup
	}

	if err := a.initRedis(ctx); err != nil {
		a.logger.Error(
			"app.Run: failed to init redis",
			zap.Error(err),
		)
		return ErrAppStartup
	}

	// Инициализация подключения к брокеру

	if err := a.initNATS(); err != nil {
		a.logger.Error(
			"app.Run: failed to init NATS",
			zap.Error(err),
		)
		return ErrAppStartup
	}

	// Инициализация необходимых утилит
	hashTool, err := tools.NewHash(a.config.HMACSignature)
	if err != nil {
		a.logger.Error(
			"app.Run: failed to init hash tool",
			zap.Error(err),
		)
		return ErrAppStartup
	}

	secretBuilder := tools.NewSecretBuilder()

	// Инициализация продюсера для брокера NATS

	natsProducer := natsBroker.NewProducer(
		a.natsJetStream,
		a.config.NATS.VerificationCreatedSubject,
		a.config.NATS.VerificationVerifiedSubject,
		a.config.NATS.VerificationFailedSubject,
		a.config.NATS.VerificationExpiredSubject,
		a.logger,
	)

	// Инициализация source

	cacheSource := redisSource.NewRedisCache(
		a.redisConn,
		a.config.Redis.CreateKeyTTL,
		a.config.Redis.AttemptKeyTTL,
		time.Duration(a.config.Redis.IdempotencyTTL)*time.Second,
	)

	verificationSource := pgsql.NewVerificationsSource(a.dbConn, a.logger)

	outboxSource := pgsql.NewOutboxSource(a.config.Instance, a.dbConn, a.logger)

	// Инициализация репозиториев

	cacheRepository := repository.NewCacheRepository(cacheSource)

	verificationRepository := repository.NewVerificationRepository(verificationSource)

	outboxRepository := repository.NewOutboxVerificationRepository(outboxSource)

	// Инициализация usecase

	verificationUsecase := usecase.NewVerificationUsecase(
		cacheRepository,
		verificationRepository,
		secretBuilder,
		hashTool,
		time.Duration(a.config.Verification.TTL)*time.Second,
		a.config.Verification.CreateLimit,
		a.config.Verification.AttemptLimit,
		a.logger,
	)

	verificationWorkerUsecase := usecase.NewVerificationWorkerUsecase(
		verificationRepository,
		outboxRepository,
		natsProducer,
		a.config.VerificationWorker.EventsLimit,
		a.config.VerificationWorker.AttemptLimit,
		time.Duration(a.config.VerificationWorker.NextRetryAtInterval)*time.Second,
		a.logger,
	)

	verificationConsumerUsecase := usecase.NewVerificationConsumer(
		cacheRepository,
		verificationRepository,
		a.logger,
	)

	cleanupWorkerUsecase, err := usecase.NewCleanupWorker(
		verificationRepository,
		outboxRepository,
		a.config.CleanupWorker.VerificationsLimit,
		time.Duration(a.config.CleanupWorker.VerificationsInterval)*time.Second,
		a.config.CleanupWorker.VerificationsToExpiredLimit,
		a.config.CleanupWorker.OutboxEventsLimit,
		time.Duration(a.config.CleanupWorker.OutboxEventsInterval)*time.Second,
		a.logger,
	)
	if err != nil {
		a.logger.Error(
			"app.Run: can't init cleanup usecase",
			zap.Error(err),
		)
		return ErrAppStartup
	}

	// Инициализация консьюмера брокера nats

	natsConsumer := natsBroker.NewNatsConsumer(
		a.natsJetStream,
		jetstream.ConsumerConfig{
			Durable:       a.config.NATS.ConsumerName,
			FilterSubject: a.config.NATS.DeliveryFailedSubject,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       time.Duration(a.config.NATS.AckWaitSec) * time.Second,
			MaxDeliver:    a.config.NATS.MaxDeliver,
		},
		a.config.NATS.VerificationStream,
		verificationConsumerUsecase,
		time.Duration(a.config.NATS.FetchRetryWait)*time.Second,
		a.logger,
	)

	eg, egCtx := errgroup.WithContext(ctx)

	eg.Go(func() error {
		defer a.stop()
		return a.startGRPCServer(egCtx, verificationUsecase)
	})

	eg.Go(func() error {
		defer a.stop()
		return natsConsumer.Run(egCtx)
	})

	eg.Go(func() error {
		defer a.stop()
		return a.startVerificationWorker(egCtx, verificationWorkerUsecase)
	})

	eg.Go(func() error {
		defer a.stop()
		return a.startCleanupWorker(egCtx, cleanupWorkerUsecase)
	})

	if err := eg.Wait(); err != nil {
		return fmt.Errorf("%w: %s", ErrAppShutdownWithError, err)
	}

	return ErrAppShutdownNormal
}

// initDb инициализация базы данных
func (a *app) initDb(ctx context.Context) error {
	db, err := sqlx.ConnectContext(
		ctx,
		"postgres",
		fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable&search_path=public",
			a.config.DB.Username,
			a.config.DB.Password,
			a.config.DB.Host,
			a.config.DB.Port,
			a.config.DB.Name),
	)
	if err != nil {
		return fmt.Errorf("app.initDb: %w", err)
	}
	a.dbConn = db

	if a.config.DB.EnableMigration {
		// Запуск миграций
		err = a.startMigrate(ctx, migrationsPath, a.config.DB.Name, a.dbConn)
		if err != nil {
			return fmt.Errorf("app.initDb: %w", err)
		}
	}

	db.SetConnMaxLifetime(time.Second * time.Duration(a.config.DB.ConnectionTTL))
	db.SetMaxOpenConns(a.config.DB.MaxOpenConnections)
	db.SetMaxIdleConns(a.config.DB.MaxIdleConnections)

	return nil
}

func (a *app) initRedis(ctx context.Context) error {
	client := redis.NewClient(
		&redis.Options{
			Addr:     fmt.Sprintf("%s:%d", a.config.Redis.Host, a.config.Redis.Port),
			Username: a.config.Redis.Username,
			Password: a.config.Redis.Password,
			DB:       a.config.Redis.DB,
		},
	)

	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("app.initRedis: %w", err)
	}

	a.redisConn = client

	return nil
}

func (a *app) initNATS() error {
	connection, err := nats.Connect(
		fmt.Sprintf("nats://%s:%d", a.config.NATS.Host, a.config.NATS.Port),

		nats.Name(ApplicationInfo.Name),
		nats.MaxReconnects(a.config.NATS.MaxReconnects),
		nats.ReconnectWait(time.Duration(a.config.NATS.ReconnectWait)*time.Millisecond),

		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			a.logger.Warn(
				"nats err disconnected",
				zap.Error(err),
			)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			a.logger.Info(
				"nats reconnected",
				zap.String("url", nc.ConnectedUrl()),
			)
		}),

		nats.ClosedHandler(func(nc *nats.Conn) {
			a.logger.Error("nats connection closed")
		}),
	)

	if err != nil {
		return fmt.Errorf("failed to connect to nats: %w", err)
	}

	js, err := jetstream.New(connection)
	if err != nil {
		return fmt.Errorf("can't create nats jetstream: %w", err)
	}

	a.natsConn = connection
	a.natsJetStream = js
	return nil
}

func (a *app) startServiceServer(ctx context.Context) error {
	// TODO: Доделать health check, добавить в GracefulShutdown

	// defer func() {
	// 	if e := recover(); e != nil {
	// 		a.logger.Error("panic: service http start", zap.Error(fmt.Errorf("%s", e)))
	// 	}
	// 	serviceHttpBranch.Die()
	// }()
	// a.serviceHTTPServer = service.NewServer(serviceHttpBranch, &service.AppInfo{
	// 	Name:      ApplicationInfo.Name,
	// 	Instance:  ApplicationInfo.Instance.String(),
	// 	BuildTime: ApplicationInfo.BuildTime,
	// 	Commit:    ApplicationInfo.Commit,
	// 	Release:   ApplicationInfo.Release,
	// })
	// if err := a.serviceHTTPServer.Run(
	// 	context.WithValue(ctx, &service.ContextKeyServiceAddr, service.MakeContextStringValue(a.config.ServiceHTTPHost)), //nolint:staticcheck
	// ); err != nil {
	// 	return fmt.Errorf("service http server is shutdown: %w", err)
	// }
	// return nil
	return nil
}

func (a *app) startGRPCServer(
	ctx context.Context,
	verificationInteractor grpcApi.VerificationUsecase,
) error {
	defer func() {
		if e := recover(); e != nil {
			a.logger.Error("panic: grpc start", zap.Error(fmt.Errorf("%s", e)))
		}
	}()

	addr := fmt.Sprintf("%s:%d", a.config.GrpcServer.Host, a.config.GrpcServer.Port)
	s := grpcApi.NewServer(addr, a.logger)

	s.RegisterServers(
		verificationInteractor,
	)

	a.grpcServer = s

	if err := a.grpcServer.Run(ctx); err != nil {
		return fmt.Errorf("grpc server is shutdown: %w", err)
	}
	return nil
}

func (a *app) startVerificationWorker(ctx context.Context, workerUsecase VerificationWorkerUsecase) error {
	ticker := time.NewTicker(time.Duration(a.config.VerificationWorker.Interval) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := workerUsecase.ProcessOutbox(ctx); err != nil {
				a.logger.Error(
					"app.startVerificationWorker: failed to process outbox",
					zap.Error(err),
				)

				return fmt.Errorf("app.startVerificationWorker: %w", err)
			}
		case <-ctx.Done():
			return nil
		}
	}
}

func (a *app) startCleanupWorker(ctx context.Context, cleanupUsecase CleanupWorkerUsecase) error {
	ticker := time.NewTicker(time.Duration(a.config.CleanupWorker.Interval) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := cleanupUsecase.ProcessExpiredVerifications(ctx); err != nil {
				a.logger.Error(
					"app.startCleanupWorker: failed to process expired verifications",
					zap.Error(err),
				)

				return fmt.Errorf("app.startCleanupWorker: failed to process expired verifications: %w", err)
			}

			if err := cleanupUsecase.DeleteOldVerifications(ctx); err != nil {
				a.logger.Error(
					"app.startCleanupWorker: failed to delete old verifications",
					zap.Error(err),
				)

				return fmt.Errorf("app.startCleanupWorker: failed to delete old verifications: %w", err)
			}

			if err := cleanupUsecase.DeleteOldOutboxEvents(ctx); err != nil {
				a.logger.Error(
					"app.startCleanupWorker: failed to delete old events",
					zap.Error(err),
				)

				return fmt.Errorf("app.startCleanupWorker: failed to delete old events: %w", err)
			}
		case <-ctx.Done():
			return nil
		}
	}
}

// GracefulShutdown graceful shutdown приложения
func (a *app) GracefulShutdown(c context.Context) (err error) {
	ctx := context.WithoutCancel(c)
	if a.redisConn != nil {
		if redisErr := a.redisConn.Close(); redisErr != nil {
			err = errors.Join(err, fmt.Errorf("can't shutdown redis connection: %w", redisErr))
		}
	}

	if a.natsConn != nil {
		// При закрытии соединения с nats, jetstream закроется, т.к внутри содержится то же соединение
		a.natsConn.Close()
	}

	if a.dbConn != nil {
		if errDb := a.dbConn.Close(); errDb != nil {
			err = errors.Join(err, fmt.Errorf("can't shutdown db connection: %w", errDb))
		}
	}

	if grpcErr := a.grpcServer.Shutdown(ctx); grpcErr != nil {
		err = errors.Join(err, fmt.Errorf("can't shutdown grpc server: %w", grpcErr))
	}

	return
}
