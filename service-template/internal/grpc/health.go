package grpc

import (
	"context"

	healthv1 "github.com/uldercarrilho/cloudlab/platform/service-template/internal/genproto/health/v1"
)

// HealthService implements the gRPC HealthService interface
type HealthService struct {
	healthv1.UnimplementedHealthServiceServer
}

// NewHealthService creates a new instance of HealthService
func NewHealthService() *HealthService {
	return &HealthService{}
}

// Check implements the HealthService.Check RPC method
func (s *HealthService) Check(ctx context.Context, req *healthv1.HealthCheckRequest) (*healthv1.HealthCheckResponse, error) {
	// For now, always return "ok" status
	// In a real implementation, you might check database connectivity,
	// external service health, etc.
	return &healthv1.HealthCheckResponse{
		Status: "ok",
	}, nil
}
