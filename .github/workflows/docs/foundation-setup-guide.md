# GitHub Actions CI/CD Foundation Setup Guide

## Overview

This guide documents the foundation setup for GitHub Actions CI/CD pipelines in the CloudLab distributed e-commerce platform. The foundation provides reusable workflow templates, environment configurations, and security baselines for all microservices.

## Directory Structure

```
.github/workflows/
├── README.md                        # Main documentation
├── templates/                       # Reusable workflow templates
│   ├── build-and-test.yml           # Build and test template
│   ├── security-scan.yml            # Security scanning template
│   ├── docker-build.yml             # Docker build template
│   ├── deploy.yml                   # Deployment template
│   └── dockerfile-template          # Dockerfile template
├── environments/                    # Environment configurations
│   ├── development.yml              # Development environment
│   ├── staging.yml                  # Staging environment
│   └── production.yml               # Production environment
├── shared/                          # Shared components
│   ├── common-steps.yml             # Common workflow steps
│   ├── notifications.yml            # Notification templates
│   └── health-checks.yml            # Health check templates
├── security/                        # Security configurations
│   └── security-baseline.yml        # Security policies
└── docs/                            # Documentation
    └── foundation-setup-guide.md    # This file
```

## Workflow Templates

### Build and Test Template (`templates/build-and-test.yml`)

**Purpose**: Reusable workflow for building and testing Go microservices.

**Features**:
- Go version matrix testing
- Unit test execution with coverage reporting
- Integration test execution
- End-to-end test execution
- Code coverage threshold validation
- Linting and formatting checks
- Artifact upload for test results and coverage reports

**Usage**:
```yaml
uses: ./.github/workflows/templates/build-and-test.yml
with:
  service-name: 'user-service'
  go-version: '1.25'
  test-timeout: '10'
  coverage-threshold: '80'
  enable-integration-tests: true
  enable-e2e-tests: false
```

### Security Scan Template (`templates/security-scan.yml`)

**Purpose**: Comprehensive security scanning for all services.

**Features**:
- SAST (Static Application Security Testing) with CodeQL
- DAST (Dynamic Application Security Testing) with OWASP ZAP
- Dependency vulnerability scanning with Trivy and Snyk
- Container image scanning
- Secret detection with TruffleHog
- License compliance checking
- Security headers validation
- Configurable severity thresholds

**Usage**:
```yaml
uses: ./.github/workflows/templates/security-scan.yml
with:
  service-name: 'user-service'
  scan-level: 'comprehensive'
  fail-on-high: true
  fail-on-medium: false
```

### Docker Build Template (`templates/docker-build.yml`)

**Purpose**: Multi-stage Docker build optimization for Go microservices.

**Features**:
- Multi-stage builds with BuildKit optimization
- Multi-architecture builds (AMD64, ARM64)
- Image signing with Cosign
- Vulnerability scanning with Trivy
- Registry push with proper tagging
- Build caching for performance
- Comprehensive build reporting

**Usage**:
```yaml
uses: ./.github/workflows/templates/docker-build.yml
with:
  service-name: 'user-service'
  dockerfile-path: './deployments/docker/Dockerfile'
  registry: 'docker.io'
  image-tag: 'latest'
  enable-multiarch: true
  enable-signing: true
```

### Deploy Template (`templates/deploy.yml`)

**Purpose**: Docker Compose-based deployment orchestration.

**Features**:
- Multiple deployment strategies (rolling, blue-green, canary)
- Environment-specific configurations
- Health check validation
- Service dependency management
- Database migration handling
- Automated rollback on failure
- Comprehensive deployment reporting

**Usage**:
```yaml
uses: ./.github/workflows/templates/deploy.yml
with:
  service-name: 'user-service'
  environment: 'staging'
  deployment-strategy: 'rolling'
  image-tag: 'v1.2.3'
  enable-health-checks: true
  enable-rollback: true
```

## Environment Configurations

### Development Environment (`environments/development.yml`)

**Characteristics**:
- Debug mode enabled
- Verbose logging
- Hot reload support
- Mock external services
- Permissive CORS settings
- 100% tracing sampling
- Single replica deployment

**Key Settings**:
- Log Level: `debug`
- Metrics: Enabled with debug mode
- Tracing: 100% sampling
- Security: Development-only settings
- Resources: Minimal (500m CPU, 512Mi memory)

### Staging Environment (`environments/staging.yml`)

**Characteristics**:
- Production-like configuration
- Moderate security settings
- Performance testing enabled
- 10% tracing sampling
- Multi-replica deployment
- Auto-scaling enabled

**Key Settings**:
- Log Level: `info`
- Metrics: Production-like
- Tracing: 10% sampling
- Security: Staging-appropriate
- Resources: Moderate (1 CPU, 1Gi memory)

### Production Environment (`environments/production.yml`)

**Characteristics**:
- Maximum security
- Optimized performance
- High availability
- 1% tracing sampling
- Multi-zone deployment
- Comprehensive monitoring

**Key Settings**:
- Log Level: `warn`
- Metrics: Full production monitoring
- Tracing: 1% sampling
- Security: Maximum security
- Resources: High (2 CPU, 2Gi memory)

## Shared Components

### Common Steps (`shared/common-steps.yml`)

**Purpose**: Reusable workflow steps to reduce duplication.

**Available Steps**:
- `setup-go`: Go environment setup
- `cache-go-modules`: Go modules caching
- `install-dependencies`: Dependency installation
- `run-linters`: Code linting
- `format-check`: Code formatting validation
- `run-unit-tests`: Unit test execution
- `generate-coverage-report`: Coverage report generation
- `check-coverage-threshold`: Coverage validation
- `run-integration-tests`: Integration test execution
- `run-e2e-tests`: End-to-end test execution
- `build-service-binary`: Binary compilation
- `test-binary`: Binary validation
- `upload-coverage-reports`: Coverage artifact upload
- `upload-test-results`: Test result artifact upload

### Notifications (`shared/notifications.yml`)

**Purpose**: Standardized notification templates for different events.

**Available Notifications**:
- `workflow-success`: Successful workflow completion
- `workflow-failure`: Failed workflow execution
- `workflow-cancelled`: Cancelled workflow
- `security-scan-results`: Security scan results
- `deployment-started`: Deployment initiation
- `rollback-initiated`: Rollback execution
- `health-check-failed`: Health check failures
- `performance-alert`: Performance threshold alerts
- `database-migration`: Database migration events
- `feature-flag-update`: Feature flag changes

### Health Checks (`shared/health-checks.yml`)

**Purpose**: Comprehensive health check templates for different scenarios.

**Available Health Checks**:
- `basic-http-health-check`: Simple HTTP endpoint check
- `advanced-http-health-check`: Multiple endpoint validation
- `grpc-health-check`: gRPC service health validation
- `database-health-check`: Database connectivity check
- `redis-health-check`: Redis connectivity check
- `kafka-health-check`: Kafka connectivity check
- `comprehensive-health-check`: All health checks combined
- `performance-health-check`: Performance metrics validation
- `dependency-health-check`: Service dependency validation
- `custom-health-check`: Custom health check execution
- `load-test-health-check`: Load testing validation
- `security-health-check`: Security headers validation

## Security Baseline

### Security Policies (`security/security-baseline.yml`)

**Vulnerability Scanning**:
- Tools: Trivy, Snyk, GitHub CodeQL
- Severity Threshold: High
- Fail on High: Enabled
- Fail on Medium: Disabled

**Secret Detection**:
- Tools: TruffleHog, GitHub Secret Scanning
- Patterns: password, secret, key, token, credential

**License Compliance**:
- Tool: License Finder
- Allowed: MIT, Apache-2.0, BSD-3-Clause, BSD-2-Clause, ISC
- Blocked: GPL-2.0, GPL-3.0, AGPL-3.0

**Container Security**:
- Tools: Trivy, Docker Bench
- Image Scanning: Enabled
- Base Image Validation: Enabled
- Non-root User: Required
- Read-only Filesystem: Preferred

## Docker Templates

### Dockerfile Template (`templates/dockerfile-template`)

**Features**:
- Multi-stage build optimization
- Alpine Linux base image
- Non-root user execution
- Health check integration
- Security best practices
- Minimal attack surface

**Build Arguments**:
- `SERVICE_NAME`: Name of the service
- `VERSION`: Version of the service
- `BUILD_DATE`: Build timestamp

**Environment Variables**:
- `SERVICE_NAME`: Service name
- `VERSION`: Service version
- `BUILD_DATE`: Build date

## Usage Guidelines

### Creating Service-Specific Workflows

1. **Copy Template**: Start with the appropriate template
2. **Customize Inputs**: Define service-specific inputs
3. **Add Service Logic**: Include service-specific steps
4. **Configure Dependencies**: Set up service dependencies
5. **Test Workflow**: Validate in development environment

### Environment-Specific Deployments

1. **Select Environment**: Choose appropriate environment config
2. **Configure Secrets**: Set up environment-specific secrets
3. **Validate Configuration**: Test configuration before deployment
4. **Monitor Deployment**: Use health checks and monitoring

### Security Integration

1. **Enable Scanning**: Configure security scanning tools
2. **Set Thresholds**: Define acceptable risk levels
3. **Monitor Results**: Track security scan results
4. **Respond to Alerts**: Address security issues promptly

## Best Practices

### Workflow Design
- Use reusable templates to reduce duplication
- Implement proper error handling and rollback
- Include comprehensive logging and monitoring
- Follow security best practices

### Environment Management
- Use environment-specific configurations
- Implement proper secret management
- Validate configurations before deployment
- Monitor environment health

### Security Integration
- Enable all security scanning tools
- Set appropriate severity thresholds
- Monitor security scan results
- Respond to security alerts promptly

### Performance Optimization
- Use build caching for faster builds
- Implement parallel execution where possible
- Optimize Docker images for size and security
- Monitor build and deployment performance

## Troubleshooting

### Common Issues

**Build Failures**:
- Check Go version compatibility
- Verify dependency versions
- Review build logs for errors
- Validate Dockerfile syntax

**Test Failures**:
- Check test environment setup
- Verify test data and fixtures
- Review test timeout settings
- Validate test dependencies

**Deployment Failures**:
- Check environment configuration
- Verify service dependencies
- Review health check settings
- Validate Docker Compose configuration

**Security Scan Failures**:
- Review vulnerability reports
- Update dependencies if needed
- Configure severity thresholds
- Address false positives

### Getting Help

1. **Check Logs**: Review workflow execution logs
2. **Validate Configuration**: Verify all settings
3. **Test Locally**: Run tests in local environment
4. **Review Documentation**: Check this guide and related docs
5. **Contact Team**: Reach out to the development team

## Future Enhancements

### Planned Improvements
- Kubernetes deployment support
- Advanced deployment strategies
- Enhanced monitoring integration
- Performance optimization tools
- Security compliance automation

### Extension Points
- Custom health check implementations
- Additional notification channels
- Enhanced security scanning
- Performance monitoring integration
- Compliance reporting automation

---

**Last Updated**: 2025-09-22
**Version**: 1.0  
**Status**: Complete
