package app

import "context"

type Server interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

type VerificationWorkerUsecase interface {
	ProcessOutbox(ctx context.Context) error
}

type CleanupWorkerUsecase interface {
	DeleteOldOutboxEvents(ctx context.Context) error
	DeleteOldVerifications(ctx context.Context) error
	ProcessExpiredVerifications(ctx context.Context) error
}
