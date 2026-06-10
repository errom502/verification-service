package grpc

import (
	"context"
	"time"

	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/tools"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type reqKey string

var ReqKey reqKey = "request"

type interceptor struct {
	logger tools.Logger
}

func NewInterceptor(logger tools.Logger) *interceptor {
	return &interceptor{
		logger: logger,
	}
}

func (i *interceptor) Unary() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp interface{}, err error) {
		return handler(ctx, req)
	}
}

func (i *interceptor) Stream() grpc.StreamServerInterceptor {
	return func(
		srv interface{},
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		return handler(srv, ss)
	}
}

func (i *interceptor) UnaryLogRequest() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp interface{}, err error) {
		return handler(context.WithValue(ctx, ReqKey, req), req)
	}
}

func (i *interceptor) UnaryLogger() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {

		start := time.Now()

		resp, err := handler(ctx, req)

		i.logger.Info(
			"grpc request",
			zap.String("method", info.FullMethod),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)

		return resp, err
	}
}

func (i *interceptor) RequestIDServerInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {

		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			md = metadata.MD{}
		}

		var requestID string

		if vals := md.Get("x-request-id"); len(vals) > 0 {
			requestID = vals[0]
		} else {
			requestID = uuid.NewString()
		}

		ctx = context.WithValue(ctx, entity.RequestID, requestID)

		return handler(ctx, req)
	}
}
