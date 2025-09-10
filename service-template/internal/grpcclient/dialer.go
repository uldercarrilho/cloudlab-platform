package grpcclient

import (
	"context"
	"fmt"
	"time"

	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// DialOptions encapsulates client dialer options for outbound gRPC connections.
type DialOptions struct {
	Address         string
	Insecure        bool
	Timeout         time.Duration
	InitialMetadata map[string]string
}

// Dial creates a client connection with sane defaults and simple retry/backoff.
func Dial(ctx context.Context, opts DialOptions) (*grpc.ClientConn, error) {
	if opts.Address == "" {
		return nil, fmt.Errorf("missing address")
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 5 * time.Second
	}

	var dialOpts []grpc.DialOption

	// Configure backoff parameters for connection retries
	bo := backoff.DefaultConfig
	bo.BaseDelay = 100 * time.Millisecond
	bo.Multiplier = 1.6
	bo.Jitter = 0.2
	bo.MaxDelay = 2 * time.Second

	dialOpts = append(dialOpts,
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: bo, MinConnectTimeout: opts.Timeout}),
	)

	if opts.Insecure {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	// Attach initial metadata (e.g., auth, request ID) to each request using an interceptor.
	if len(opts.InitialMetadata) > 0 {
		md := metadata.New(opts.InitialMetadata)
		dialOpts = append(dialOpts, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
			ctx = metadata.NewOutgoingContext(ctx, md)
			start := time.Now()
			err := invoker(ctx, method, req, reply, cc, callOpts...)
			duration := float64(time.Since(start).Microseconds()) / 1000.0
			if err != nil {
				log.WithFields(log.Fields{
					"grpc.method": method,
					"duration_ms": duration,
				}).WithError(err).Warn("grpc client request failed")
			} else {
				log.WithFields(log.Fields{
					"grpc.method": method,
					"duration_ms": duration,
				}).Info("grpc client request completed")
			}
			return err
		}))
	}

	// Use grpc.NewClient instead of deprecated grpc.DialContext
	// Note: grpc.NewClient doesn't block on connection establishment
	return grpc.NewClient(opts.Address, dialOpts...)
}
