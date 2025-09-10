package grpcserver

import (
	"context"
	"expvar"
	"fmt"
	"net"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

var (
	grpcServerCallsTotal    = expvar.NewMap("grpc_server_calls_total")
	grpcServerErrorsTotal   = expvar.NewMap("grpc_server_errors_total")
	grpcServerDurationMsSum = expvar.NewMap("grpc_server_duration_ms_sum")
)

// Start initializes and starts a gRPC server using the provided configuration.
// The registrar callback can register generated gRPC services on the server instance.
// It returns a shutdown function to gracefully stop the server.
func Start(cfg config.GrpcConfig, registrar func(s *grpc.Server)) (func(context.Context) error, error) {
	address := fmt.Sprintf(":%d", cfg.Port)

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen gRPC on %s: %w", address, err)
	}

	serverOptions := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(cfg.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(cfg.MaxSendMsgSize),
		grpc.UnaryInterceptor(chainUnaryInterceptors(
			requestIDUnaryInterceptor(),
			metricsUnaryInterceptor(),
			loggingUnaryInterceptor(),
			authUnaryInterceptor(cfg),
		)),
		grpc.StreamInterceptor(chainStreamInterceptors(
			requestIDStreamInterceptor(),
			metricsStreamInterceptor(),
			loggingStreamInterceptor(),
			authStreamInterceptor(cfg),
		)),
	}

	grpcServer := grpc.NewServer(serverOptions...)

	if cfg.Reflection {
		reflection.Register(grpcServer)
	}

	// Allow caller to register services
	if registrar != nil {
		registrar(grpcServer)
	}

	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			// Serve only returns on error; normal shutdown uses GracefulStop below
			log.Errorf("gRPC serve error: %v", err)
		}
	}()

	shutdown := func(ctx context.Context) error {
		stopped := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
			return nil
		case <-ctx.Done():
			// Force close on timeout/cancellation
			go grpcServer.Stop()
			return ctx.Err()
		}
	}

	return shutdown, nil
}

// --- Interceptors ---

func chainUnaryInterceptors(interceptors ...grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		n := len(interceptors)
		var chain grpc.UnaryHandler
		chain = func(currentCtx context.Context, currentReq interface{}) (interface{}, error) {
			return handler(currentCtx, currentReq)
		}
		for i := n - 1; i >= 0; i-- {
			next := chain
			interceptor := interceptors[i]
			chain = func(currentCtx context.Context, currentReq interface{}) (interface{}, error) {
				return interceptor(currentCtx, currentReq, info, next)
			}
		}
		return chain(ctx, req)
	}
}

func chainStreamInterceptors(interceptors ...grpc.StreamServerInterceptor) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		n := len(interceptors)
		var chain grpc.StreamHandler
		chain = func(currentSrv interface{}, currentStream grpc.ServerStream) error {
			return handler(currentSrv, currentStream)
		}
		for i := n - 1; i >= 0; i-- {
			next := chain
			interceptor := interceptors[i]
			chain = func(currentSrv interface{}, currentStream grpc.ServerStream) error {
				return interceptor(currentSrv, currentStream, info, next)
			}
		}
		return chain(srv, ss)
	}
}

// requestIDUnaryInterceptor propagates X-Request-ID from metadata to context logs.
func requestIDUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		requestID := ""
		if md != nil {
			if vals := md.Get("x-request-id"); len(vals) > 0 {
				requestID = vals[0]
			}
		}
		if requestID != "" {
			ctx = context.WithValue(ctx, ctxKeyRequestID{}, requestID)
		}
		return handler(ctx, req)
	}
}

// requestIDStreamInterceptor adds request id context for streams as well.
func requestIDStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		md, _ := metadata.FromIncomingContext(ss.Context())
		requestID := ""
		if md != nil {
			if vals := md.Get("x-request-id"); len(vals) > 0 {
				requestID = vals[0]
			}
		}
		if requestID != "" {
			wrapped := &serverStreamWithContext{ServerStream: ss, ctx: context.WithValue(ss.Context(), ctxKeyRequestID{}, requestID)}
			return handler(srv, wrapped)
		}
		return handler(srv, ss)
	}
}

// metricsUnaryInterceptor records call counts and durations in expvar.
func metricsUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		method := info.FullMethod
		grpcServerCallsTotal.Add(method, 1)
		if err != nil {
			grpcServerErrorsTotal.Add(method, 1)
		}
		grpcServerDurationMsSum.Add(method, time.Since(start).Milliseconds())
		return resp, err
	}
}

// metricsStreamInterceptor tracks stream start/stop as a single call metric.
func metricsStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		method := info.FullMethod
		grpcServerCallsTotal.Add(method, 1)
		err := handler(srv, ss)
		if err != nil {
			grpcServerErrorsTotal.Add(method, 1)
		}
		grpcServerDurationMsSum.Add(method, time.Since(start).Milliseconds())
		return err
	}
}

// loggingUnaryInterceptor adds basic access logging.
func loggingUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		dur := time.Since(start)
		requestID, _ := ctx.Value(ctxKeyRequestID{}).(string)
		entry := log.WithFields(log.Fields{"grpc.method": info.FullMethod, "duration_ms": float64(dur.Microseconds()) / 1000.0})
		if requestID != "" {
			entry = entry.WithField("request_id", requestID)
		}
		if err != nil {
			entry.WithError(err).Warn("grpc request failed")
		} else {
			entry.Info("grpc request completed")
		}
		return resp, err
	}
}

// loggingStreamInterceptor logs stream start/stop.
func loggingStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		requestID, _ := ss.Context().Value(ctxKeyRequestID{}).(string)
		entry := log.WithFields(log.Fields{"grpc.method": info.FullMethod, "stream": true})
		if requestID != "" {
			entry = entry.WithField("request_id", requestID)
		}
		entry.Info("grpc stream started")
		err := handler(srv, ss)
		if err != nil {
			entry.WithError(err).Warn("grpc stream failed")
		} else {
			entry.Info("grpc stream completed")
		}
		return err
	}
}

// authUnaryInterceptor optionally enforces presence of an auth header.
func authUnaryInterceptor(cfg config.GrpcConfig) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if !cfg.Auth.Enabled {
			return handler(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		headers := md.Get(strings.ToLower(cfg.Auth.Header))
		if len(headers) == 0 || strings.TrimSpace(headers[0]) == "" {
			return nil, status.Errorf(codes.Unauthenticated, "missing auth header")
		}
		return handler(ctx, req)
	}
}

// authStreamInterceptor enforces auth header for streams when enabled.
func authStreamInterceptor(cfg config.GrpcConfig) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !cfg.Auth.Enabled {
			return handler(srv, ss)
		}
		md, _ := metadata.FromIncomingContext(ss.Context())
		headers := md.Get(strings.ToLower(cfg.Auth.Header))
		if len(headers) == 0 || strings.TrimSpace(headers[0]) == "" {
			return status.Errorf(codes.Unauthenticated, "missing auth header")
		}
		return handler(srv, ss)
	}
}

// --- helpers ---

type ctxKeyRequestID struct{}

type serverStreamWithContext struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *serverStreamWithContext) Context() context.Context { return w.ctx }
