# Health Check Endpoints

This service implements the standard Kubernetes health check endpoints following industry conventions.

## Endpoints

### `/startupz` - Startup Probe
- **Purpose**: Indicates if the service has completed initialization
- **Kubernetes Use**: Prevents the liveness probe from killing the container during startup
- **Response**: 
  - `200 OK` - Service has completed startup
  - `503 Service Unavailable` - Service is still initializing
- **Implementation**: Checks if service initialization is complete (database migrations, cache warming, etc.)

### `/healthz` - Liveness Probe  
- **Purpose**: Indicates if the process is alive and running
- **Kubernetes Use**: Determines if the container should be restarted
- **Response**: 
  - `200 OK` - Process is alive
  - `500+` - Process should be restarted
- **Implementation**: Basic process health check

### `/readyz` - Readiness Probe
- **Purpose**: Indicates if the service is ready to accept traffic
- **Kubernetes Use**: Determines if traffic should be routed to this instance
- **Response**:
  - `200 OK` - Ready to accept traffic
  - `503 Service Unavailable` - Not ready (dependencies down, overloaded, etc.)
- **Implementation**: Checks dependencies and service state

## Response Format

All endpoints return JSON with this structure:

```json
{
  "status": "ok|ready|starting|started",
  "checks": {
    "database": "ok",
    "cache": "ok"
  },
  "timestamp": "2025-01-27T10:30:00Z"
}
```

## Kubernetes Integration

Example pod spec with all three probes:

```yaml
apiVersion: v1
kind: Pod
spec:
  containers:
  - name: service-template
    image: service-template:latest
    ports:
    - containerPort: 8080
    startupProbe:
      httpGet:
        path: /startupz
        port: 8080
      initialDelaySeconds: 10
      periodSeconds: 5
      timeoutSeconds: 3
      failureThreshold: 30
    livenessProbe:
      httpGet:
        path: /healthz
        port: 8080
      initialDelaySeconds: 30
      periodSeconds: 10
      timeoutSeconds: 3
      failureThreshold: 3
    readinessProbe:
      httpGet:
        path: /readyz
        port: 8080
      initialDelaySeconds: 5
      periodSeconds: 5
      timeoutSeconds: 3
      failureThreshold: 3
```

## Naming Convention

The `*z` suffix is a Kubernetes convention used by:
- Kubernetes core components (kube-apiserver, kubelet)
- Major projects (Istio, Prometheus, Grafana)
- Cloud providers' managed services

This ensures compatibility with:
- Kubernetes health check mechanisms
- Monitoring and observability tools
- Load balancers and service meshes
- Operational runbooks and procedures

## Future Enhancements

The startup probe can be enhanced to check:
- Database migrations completed
- Cache warming finished
- External service connectivity
- Configuration validation
- Resource initialization

The readiness probe can be enhanced to check:
- Database connectivity
- Cache availability
- External service dependencies
- Resource utilization
- Circuit breaker states
