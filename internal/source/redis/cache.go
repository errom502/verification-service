package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// incrIfNotExceededScript - атомарно инкрементирует счётчик только если текущее значение
// не достигло лимита. Если ключ создаётся впервые — устанавливает TTL.
// Если лимит уже достигнут — возвращает текущее значение без инкремента.
//
// KEYS[1] - ключ счётчика
// ARGV[1] - TTL в секундах
// ARGV[2] - лимит
var incrIfNotExceededScript = redis.NewScript(`
	local current = redis.call("GET", KEYS[1])
	current = tonumber(current) or 0

	if current >= tonumber(ARGV[2]) then
		return current
	end

	local new = redis.call("INCR", KEYS[1])
	if new == 1 then
		redis.call("EXPIRE", KEYS[1], ARGV[1])
	end

	return new
`)

// incrWithScript - атомарно инкрементирует счётчик и устанавливает TTL при создании ключа.
// Используется когда инкремент нужен всегда, без проверки лимита (например, для попыток подтверждения).
//
// KEYS[1] - ключ счётчика
// ARGV[1] - TTL в секундах
var incrWithScript = redis.NewScript(`
	local current = redis.call("INCR", KEYS[1])

	if current == 1 then
		redis.call("EXPIRE", KEYS[1], ARGV[1])
	end

	return current
`)

type redisCache struct {
	client *redis.Client
	//  Время жизни ключа создания верификации в секундах
	// Используется тип int для передачи в скрипт
	createKeyTTL int
	// Время жизни ключа попытки подтверждения верификации в секундах
	attemptKeyTTL int
	// Время жизни ключа идемпотентности в секундах
	keyTTL time.Duration
}

func NewRedisCache(
	clientConn *redis.Client,
	createKeyTTL int,
	attemptKeyTTL int,
	keyTTL time.Duration,
) *redisCache {
	return &redisCache{
		client:        clientConn,
		createKeyTTL:  createKeyTTL,
		attemptKeyTTL: attemptKeyTTL,
		keyTTL:        keyTTL,
	}
}

// IncrementCreateKey атомарно инкрементирует счётчик создания верификаций для данного провайдера и target.
// Если текущее значение уже достигло лимита — счётчик не инкрементируется, возвращается текущее значение.
// Если ключ создаётся впервые — устанавливается TTL равный createKeyTTL.
//
// Ключ: verify:<providerType>:<value>
func (r *redisCache) IncrementCreateKey(
	ctx context.Context,
	providerType entity.ProviderType,
	value string,
	limit int,
) (int, error) {
	result := incrIfNotExceededScript.Run(
		ctx,
		r.client,
		[]string{
			fmt.Sprintf("verify:%s:%s", providerType.String(), value),
		},
		r.createKeyTTL,
		limit,
	)

	if err := result.Err(); err != nil {
		return 0, fmt.Errorf("redisCache.IncrementCreateKey: %w", err)
	}

	count, err := result.Int()
	if err != nil {
		return 0, fmt.Errorf("redisCache.IncrementCreateKey: can't get count from result: %w", err)
	}

	return count, nil
}

// DeleteCreateKey удаляет ключ создания верификации для данного провайдера и значения.
func (r *redisCache) DeleteCreateKey(
	ctx context.Context,
	providerType entity.ProviderType,
	value string,
) error {
	_, err := r.client.Del(
		ctx,
		fmt.Sprintf("verify:%s:%s", providerType.String(), value),
	).Result()

	if err != nil {
		return fmt.Errorf("redisCache.DeleteCreateKey: %w", err)
	}

	return nil

}

// IncrementVerifyAttemptKey атомарно инкрементирует счётчик попыток подтверждения верификации.
// Если ключ создаётся впервые — устанавливается TTL равный attemptKeyTTL.
// Инкремент происходит всегда — проверка лимита выполняется в usecase.
//
// Ключ: verify:attempt:<verificationID>
func (r *redisCache) IncrementVerifyAttemptKey(
	ctx context.Context,
	verificationID uuid.UUID,
) (int, error) {
	result := incrWithScript.Run(
		ctx,
		r.client,
		[]string{
			fmt.Sprintf("verify:attempt:%s", verificationID.String()),
		},
		r.attemptKeyTTL,
	)

	if err := result.Err(); err != nil {
		return 0, fmt.Errorf("redisCache.IncrementVerifyAttemptKey: %w", err)
	}

	count, err := result.Int()
	if err != nil {
		return 0, fmt.Errorf("redisCache.IncrementVerifyAttemptKey: can't get count from result: %w", err)
	}

	return count, nil
}

// DeleteVerifyAttemptKey удаляет ключ попыток подтверждения верификации для заданного провайдера и значения.
func (r *redisCache) DeleteVerifyAttemptKey(
	ctx context.Context,
	providerType entity.ProviderType,
	value string,
) error {
	_, err := r.client.Del(
		ctx,
		fmt.Sprintf("verify:%s:%s:attempt", providerType.String(), value),
	).Result()

	if err != nil {
		return fmt.Errorf("redisCache.DeleteAttemptKey: %w", err)
	}

	return nil
}

// LockEventByID атомарно создает ключ идемпотентности для события.
// Возвращает true, если ключ создан, false если ключ уже существует.
func (r *redisCache) LockEventByID(ctx context.Context, eventID uuid.UUID) (bool, error) {
	res, err := r.client.SetArgs(
		ctx,
		fmt.Sprintf("processing:event:%s", eventID.String()),
		1,
		redis.SetArgs{
			Mode: "NX",
			TTL:  r.keyTTL,
		},
	).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return false, nil
		}

		return false, fmt.Errorf("redisCache.LockEventByID: redis set args: %w", err)
	}
	return res == "OK", nil
}

// DeleteEventByID удаляет ключ идемпотентности для события.
func (r *redisCache) DeleteEventByID(ctx context.Context, eventID uuid.UUID) error {
	_, err := r.client.Del(
		ctx,
		fmt.Sprintf("processing:event:%s", eventID.String()),
	).Result()

	if err != nil {
		return fmt.Errorf("redisCache.DeleteEventByID: %w", err)
	}

	return nil
}
