package grpc

import (
	"context"
	"fmt"
	"net"
	"time"

	presenter "github.com/errom502/verification-service/internal/api/grpc/presenter"
	"github.com/errom502/verification-service/internal/tools"

	verificationv1 "github.com/errom502/protolib/gen/verification-service/v1"
	grpcMiddlewareRecovery "github.com/grpc-ecosystem/go-grpc-middleware/recovery"
	grpcPrometheus "github.com/grpc-ecosystem/go-grpc-prometheus"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcHealth "google.golang.org/grpc/health"
	grpcHealthV1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

type server struct {
	addr   string
	server *grpc.Server
	logger tools.Logger
}

func NewServer(addr string, logger tools.Logger) *server {
	recoveryHandler := func(p interface{}) error {
		logger.Error(
			"grpc panic recovered",
			zap.Any("panic", p),
			zap.Stack("stack"),
		)

		return status.Error(
			codes.Internal,
			"internal server error",
		)
	}

	recoveryOpts := []grpcMiddlewareRecovery.Option{
		grpcMiddlewareRecovery.WithRecoveryHandler(recoveryHandler),
	}

	interceptor := NewInterceptor(logger)

	s := grpc.NewServer(
		grpc.KeepaliveParams(
			keepalive.ServerParameters{
				MaxConnectionIdle: 5 * time.Minute,
				Time:              30 * time.Second,
				Timeout:           10 * time.Second,
			},
		),

		grpc.MaxRecvMsgSize(4*1024*1024),
		grpc.MaxSendMsgSize(4*1024*1024),

		grpc.ChainUnaryInterceptor(
			grpcMiddlewareRecovery.UnaryServerInterceptor(recoveryOpts...),

			grpcPrometheus.UnaryServerInterceptor,
			interceptor.RequestIDServerInterceptor(),

			interceptor.UnaryLogger(),
			interceptor.Unary(),
		),

		grpc.ChainStreamInterceptor(
			grpcMiddlewareRecovery.StreamServerInterceptor(recoveryOpts...),

			grpcPrometheus.StreamServerInterceptor,

			interceptor.Stream(),
		),
	)

	grpcPrometheus.EnableHandlingTimeHistogram()
	grpcPrometheus.Register(s)

	healthServer := grpcHealth.NewServer()
	grpcHealthV1.RegisterHealthServer(s, healthServer)

	return &server{
		addr:   addr,
		server: s,
		logger: logger,
	}
}

func (s *server) Run(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("grpc listen error: %w", err)
	}

	go func() {
		<-ctx.Done()
		err := s.Shutdown(ctx)
		if err != nil {
			s.logger.Error("can't shutdown grpc server", zap.Error(err))
			return
		}
	}()

	s.logger.Info("grpc server started", zap.String("server-host", s.addr))
	if err := s.server.Serve(lis); err != nil {
		return fmt.Errorf("grpc server shutdown: %w", err)
	}
	return nil
}

func (s *server) Shutdown(_ context.Context) error {
	s.server.GracefulStop()
	return nil
}

func (s *server) RegisterServers(
	verificationInteractor VerificationUsecase,
) {
	verificationPresenter := presenter.NewVerificationPresenter()

	verificationv1.RegisterVerificationServiceServer(s.server, NewVerificationServer(verificationInteractor, verificationPresenter))

	reflection.Register(s.server)
}
