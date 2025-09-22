# GitHub Actions CI/CD Workflows

This directory contains GitHub Actions workflows for the CloudLab distributed e-commerce platform's microservices architecture.

## Directory Structure

```
.github/workflows/
├── README.md                           # This file
├── templates/                          # Reusable workflow templates
│   ├── build-and-test.yml             # Build and test template
│   ├── security-scan.yml              # Security scanning template
│   ├── docker-build.yml               # Docker build template
│   └── deploy.yml                     # Deployment template
├── services/                          # Service-specific workflows
│   ├── auth-service.yml               # Authentication service pipeline
│   ├── user-service.yml               # User management service pipeline
│   ├── product-service.yml            # Product catalog service pipeline
│   ├── order-service.yml              # Order processing service pipeline
│   ├── payment-service.yml            # Payment processing service pipeline
│   ├── analytics-service.yml          # Analytics service pipeline
│   ├── search-service.yml             # Search service pipeline
│   └── content-service.yml            # Content management service pipeline
├── environments/                      # Environment-specific configurations
│   ├── development.yml                # Development environment config
│   ├── staging.yml                    # Staging environment config
│   └── production.yml                 # Production environment config
└── shared/                           # Shared workflow components
    ├── common-steps.yml               # Common workflow steps
    ├── notifications.yml              # Notification templates
    └── health-checks.yml              # Health check templates
```

## Workflow Templates

### Build and Test Template (`templates/build-and-test.yml`)
Reusable workflow for building and testing Go microservices with:
- Go version matrix testing
- Unit test execution
- Integration test execution
- Code coverage reporting
- Linting and formatting checks

### Security Scan Template (`templates/security-scan.yml`)
Comprehensive security scanning including:
- SAST (Static Application Security Testing)
- DAST (Dynamic Application Security Testing)
- Dependency vulnerability scanning
- Container image scanning
- Secret detection

### Docker Build Template (`templates/docker-build.yml`)
Multi-stage Docker build optimization with:
- BuildKit optimization
- Multi-architecture builds
- Image signing and verification
- Registry push with proper tagging

### Deploy Template (`templates/deploy.yml`)
Deployment orchestration with:
- Environment-specific configurations
- Health check validation
- Rollback capabilities
- Service dependency management

## Service-Specific Workflows

Each microservice has its own workflow file that:
- Extends the appropriate templates
- Implements service-specific logic
- Handles service dependencies
- Manages database migrations
- Coordinates with other services

## Environment Configurations

Environment-specific configurations define:
- Deployment targets
- Resource requirements
- Security policies
- Monitoring configurations
- Feature flags

## Usage

### Triggering Workflows

Workflows are triggered by:
- **Push to main**: Full CI/CD pipeline execution
- **Pull Request**: CI pipeline with security scanning
- **Tag creation**: Production deployment pipeline
- **Manual dispatch**: On-demand execution

### Customizing Workflows

1. **Service-specific customizations**: Modify the service workflow files
2. **Template modifications**: Update templates for global changes
3. **Environment changes**: Modify environment configuration files
4. **New services**: Create new service workflow files following the template pattern

## Security Considerations

- All secrets are managed through GitHub Secrets
- Container images are signed and verified
- Security scanning is mandatory for all deployments
- Access control is enforced through GitHub permissions

## Monitoring and Observability

- All workflows integrate with monitoring stack
- Deployment events are tracked in distributed tracing
- Metrics are collected for pipeline performance
- Alerts are configured for pipeline failures

## Troubleshooting

See the [Troubleshooting Guide](../../docs/development/troubleshooting/ci-cd-troubleshooting.md) for common issues and solutions.

## Related Documentation

- [Development Guidelines](../../docs/development/guidelines/)
- [Security Best Practices](../../docs/development/guidelines/security-best-practices.md)
- [Deployment Strategies](../../docs/architecture/patterns/deployment-patterns.md)
- [Monitoring and Observability](../../docs/architecture/decisions/ADR-008-monitoring-observability.md)
