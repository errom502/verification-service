package config

import (
	"fmt"
	"log"

	"github.com/jessevdk/go-flags"
)

type Config struct {
	// LogLevel уровень логирования
	LogLevel string `long:"log-level" description:"Log level: panic, fatal, warn, info, debug" env:"LOG_LEVEL" default:"warn"`
	// AppName наименование сервиса
	AppName string `long:"appname" env:"APP_NAME" default:"verification-service"`
	// Environment окружение
	Environment string `long:"eviroment" env:"ENVIRONMENT" description:"App environment (develop, test, prod)" default:"develop"`
	// DevMode режим отладки
	DevMode bool `long:"dev-mode" env:"DEV_MODE" description:"Developer mode"`
	MaxCpu  int  `long:"max-cpu" env:"MAX_CPU" description:"Max cpu usage (GOMAXPROC)" default:"0"`

	// Instance имя экземпляра сервиса для нескольких реплик
	Instance string `long:"instance" env:"INSTANCE" description:"Instance name for this service (ex. for multiple replicas)" default:"1"`

	// TODO: в будущем реализовать
	// ServiceHTTPHost хост-адрес для входящих HTTP-подключений healthz, readyz, info
	//ServiceHTTPHost string `long:"service-host" env:"SERVICE_HOST" description:"Host for service HTTP-server (ex. 127.0.0.1:8080)" default:":8080"`

	// DB конфигурация для подключения к базе данных
	DB *DB
	// Redis конфигурация для подключения к Redis серверу
	Redis *Redis
	// NATS конфигурация для подключения к NATS серверу
	NATS *NATS
	// GrpcServer конфигурация для сервера grpc
	GrpcServer *GrpcServer

	// Verification настройка параметров для работы с верификацией
	Verification *Verification

	// VerificationWorker параметры воркера верификаций
	VerificationWorker *VerificationWorker

	// CleanupWorker параметры воркера очистки
	CleanupWorker *CleanupWorker

	// HMACSignature секрет для HMAC-SHA256.
	// Передаётся как base64-encoded 32-byte key.
	// После декодирования длина должна быть ровно 32 байта.
	HMACSignature string `long:"hmac-signature" env:"HMAC_SIGNATURE" required:"true"`
}

// NATS конфигурация для подключения к NATS серверу
type NATS struct {
	// Host адрес NATS сервера
	Host string `long:"nats-host" env:"NATS_HOST" description:"NATS host" required:"true"`
	// Port порт NATS сервера
	Port int `long:"nats-port" env:"NATS_PORT" description:"NATS port" required:"true"`

	// VerificationStream имя стрима для верификаций
	VerificationStream string `long:"nats-stream" env:"NATS_STREAM" default:"VERIFICATION"`
	// ConsumerName имя потребителя для подписки на события
	ConsumerName string `long:"nats-consumer-name" env:"NATS_CONSUMER_NAME" default:"verification-service"`
	// AckWaitSec время ожидания подтверждения в секундах
	AckWaitSec int `long:"nats-ack-wait-sec" env:"NATS_ACK_WAIT_SEC" default:"30"`
	// MaxDeliver максимальное количество попыток доставки сообщения
	MaxDeliver int `long:"nats-max-deliver" env:"NATS_MAX_DELIVER" default:"10"`

	// DeliveryFailedSubject тема подписки на входящие события о неудачной доставке письма
	// verification.*.delivery_failed
	DeliveryFailedSubject string `long:"nats-delivery-failed-subject" env:"NATS_DELIVERY_FAILED_SUBJECT" description:"NATS delivery failed subject" default:"verification.*.delivery_failed"`

	// VerificationCreatedSubject тема для отправки события создания верификации
	// verification.%s.created — %s подставляется в коде
	VerificationCreatedSubject string `long:"nats-verification-created-subject" env:"NATS_VERIFICATION_CREATED_SUBJECT" description:"NATS verification created subject" default:"verification.%s.created"`
	// VerificationVerifiedSubject - тема для отправки события успешной верификации(финальное состояние)
	VerificationVerifiedSubject string `long:"nats-verification-verified-subject" env:"NATS_VERIFICATION_VERIFIED_SUBJECT" default:"verification.verified"`
	// VerificationFailedSubject - тема для отправки события ошибки верификации(финальное состояние)
	VerificationFailedSubject string `long:"nats-verification-failed-subject" env:"NATS_VERIFICATION_FAILED_SUBJECT" default:"verification.failed"`
	// VerificationExpiredSubject - тема для отправки события истекшей верификации(финальное состояние)
	VerificationExpiredSubject string `long:"nats-verification-expired-subject" env:"NATS_VERIFICATION_EXPIRED_SUBJECT" default:"verification.expired"`

	// MaxReconnects количество попыток переподключения к NATS серверу
	MaxReconnects int `long:"nats-max-reconnects" env:"NATS_MAX_RECONNECTS" description:"NATS max reconnects" default:"10"`
	// ReconnectWait время ожидания между попытками переподключения к NATS серверу в секундах
	ReconnectWait int `long:"nats-reconnect-wait" env:"NATS_RECONNECT_WAIT" description:"NATS reconnect wait time in seconds" default:"5000"`
	// FetchRetryWait время ожидания в секундах перед повторной попыткой чтения сообщений из JetStream
	FetchRetryWait int `long:"nats-fetch-retry-wait" env:"NATS_FETCH_RETRY_WAIT" default:"10"`
}

// Redis конфигурация для подключения к Redis серверу
type Redis struct {
	// Host адрес Redis сервера
	Host string `long:"redis-host" env:"REDIS_HOST" description:"Redis host" required:"true"`
	// Port порт Redis сервера
	Port int `long:"redis-port" env:"REDIS_PORT" description:"Redis port" required:"true"`
	// Username имя пользователя для подключения к Redis серверу
	Username string `long:"redis-user" env:"REDIS_USER" description:"Redis user" default:""`
	// Password пароль для подключения к Redis серверу
	Password string `long:"redis-pass" env:"REDIS_PASS" description:"Redis password" default:""`
	// DB номер базы данных Redis
	DB int `long:"redis-db" env:"REDIS_DB" description:"Redis database" required:"true"`
	// CreateKeyTTL время жизни ключа создания верификации в секундах
	CreateKeyTTL int `long:"redis-create-key-ttl-sec" env:"REDIS_CREATE_KEY_TTL_SEC" description:"Redis ttl for key of creating verification" default:"60"`
	// AttemptKeyTTL время жизни ключа попытки подтверждения верификации в секундах
	AttemptKeyTTL int `long:"redis-attempt-key-ttl-sec" env:"REDIS_ATTEMPT_KEY_TTL_SEC" default:"60"`
	// IdempotencyTTL время жизни в секундах идемпотентности в Redis
	IdempotencyTTL int `long:"redis-idempotency-ttl-sec" env:"REDIS_IDEMPOTENCY_TTL_SEC" default:"60"`
}

// DB настройки базы данных
type DB struct {
	// Host Хост для DB
	Host string `long:"dbhost" description:"DB host" env:"POSTGRES_HOST" required:"true"`
	// Port Порт для DB
	Port int `long:"dbport" description:"DB port" env:"POSTGRES_PORT" required:"true"`
	// Name Имя базы данных для DB
	Name string `long:"dbname" description:"DB name" env:"POSTGRES_DB" required:"true"`
	// Username Пользователь для DB
	Username string `long:"dbusername" description:"DB username" env:"POSTGRES_USER" required:"true"`
	// Password Пароль для DB
	Password string `long:"dbpassword" description:"DB password" env:"POSTGRES_PASSWORD" required:"true"`
	// EnableMigration производить ли миграцию при старте миграции
	EnableMigration bool `long:"migration-enable" description:"Enable migrations to DB" env:"ENABLE_MIGRATION"`
	// ConnectionTTL максимальное время жизни подключения
	ConnectionTTL int `long:"db-connection-ttl" description:"DB connection ttl (seconds)" env:"POSTGRES_CONN_TTL" default:"10"`
	// MaxOpenConnections максимальное число откртых соединений
	MaxOpenConnections int `long:"db-max-connections" description:"DB maximum opened connections" env:"POSTGRES_MAX_OPEN_CONN" default:"9"`
	// MaxIdleConnections максимальное число простаивающих соединений
	MaxIdleConnections int `long:"db-max-idle-connections" description:"DB maximum idle connections" env:"POSTGRES_MAX_IDLE_CONN" default:"8"`
}

// Verification настройка параметров для работы с верификацией
type Verification struct {
	// TTL Время жизни активной верификации (со статусом pending) в секундах
	TTL int `long:"verification-ttl-sec" env:"VERIFICATION_TTL" default:"86400"`

	// CreateLimit максимальное количество запросов на создание
	// верификации для одной цели за время redis.CreateKeyTTL.
	CreateLimit int `long:"verification-create-limit" env:"VERIFICATION_CREATE_LIMIT" default:"5"`

	// AttemptLimit максимальное количество попыток подтверждения
	// одной цели за время redis.AttemptKeyTTL.
	AttemptLimit int `long:"verification-attempt-limit" env:"VERIFICATION_ATTEMPT_LIMIT" default:"10"`
}

// GrpcServer настройка grpc сервера
type GrpcServer struct {
	// Host Хост для Grpc-сервера
	Host string `long:"grpc-host" description:"Listen grpc host" env:"GRPC_HOST" default:"0.0.0.0"`
	// Port Порт для Grpc-сервера
	Port int `long:"grpc-port" description:"Listen grpc port" env:"GRPC_PORT" default:"9999"`
}

// Параметр воркера верификаций
type VerificationWorker struct {
	// EventsLimit максимальное количество событий для обработки за один раз из outbox.
	EventsLimit int `long:"verification-worker-events-limit" env:"VERIFICATION_WORKER_EVENTS_LIMIT" default:"100"`
	// AttemptLimit максимальное количество попыток отправки события в nats.
	AttemptLimit int `long:"verification-worker-attempt-limit" env:"VERIFICATION_WORKER_ATTEMPT_LIMIT" default:"10"`
	// NextRetryAtInterval интервал в секундах для следующей попытки отправки события в nats.
	NextRetryAtInterval int `long:"verification-worker-next-retry-at-interval" env:"VERIFICATION_WORKER_NEXT_RETRY_AT_INTERVAL" description:"Interval for next retry at verification worker in seconds" default:"30"`
	// Interval интервал работы воркера.
	Interval int `long:"verification-worker-interval" env:"VERIFICATION_WORKER_INTERVAL" description:"Interval for running verification worker in seconds" default:"10"`
}

// Параметры воркера очистки
type CleanupWorker struct {
	// VerificationsLimit максимальное количество устаревших верификаций для удаления за один раз.
	VerificationsLimit int `long:"cleanup-worker-verifications-limit" env:"CLEANUP_WORKER_VERIFICATIONS_LIMIT" default:"100"`
	// VerificationsToExpiredLimit максимальное количество верификаций для перевода в статус expired за один раз.
	VerificationsToExpiredLimit int `long:"cleanup-worker-verifications-to-expired-limit" env:"CLEANUP_WORKER_VERIFICATIONS_TO_EXPIRED_LIMIT" default:"100"`
	// VerificationsInterval интервал в секундах для определения устаревших верификаций.
	VerificationsInterval int `long:"cleanup-worker-verifications-interval" env:"CLEANUP_WORKER_VERIFICATIONS_INTERVAL" description:"Interval for deleting old verifications in seconds" default:"3600"`
	// OutboxEventsLimit максимальное количество устаревших событий для удаления за один раз.
	OutboxEventsLimit int `long:"cleanup-worker-outbox-events-limit" env:"CLEANUP_WORKER_OUTBOX_EVENTS_LIMIT" default:"100"`
	// OutboxEventsInterval интервал для определения устаревших событий в outbox.
	OutboxEventsInterval int `long:"cleanup-worker-outbox-events-interval" env:"CLEANUP_WORKER_OUTBOX_EVENTS_INTERVAL" description:"Interval for deleting old outbox events in seconds" default:"3600"`
	// Interval интервал в секундах работы воркера.
	Interval int `long:"cleanup-worker-interval" env:"CLEANUP_WORKER_INTERVAL" description:"Interval for running cleanup worker in seconds" default:"1300"`
}

func NewConfig() (*Config, error) {
	var cfg Config
	parser := flags.NewParser(&cfg, flags.Default|flags.IgnoreUnknown)
	_, err := parser.Parse()
	if err != nil {
		parser.WriteHelp(log.Writer())
		return nil, fmt.Errorf("config parse failed: %w", err)
	}

	return &cfg, nil
}
