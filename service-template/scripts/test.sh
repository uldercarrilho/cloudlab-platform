#!/usr/bin/env bash
# Enhanced test script for CloudLab service template testing framework
set -euo pipefail

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Default values
TEST_TYPE="all"
COVERAGE=false
VERBOSE=false
RACE=false
SHORT=false
CLEANUP=true

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -t|--type)
            TEST_TYPE="$2"
            shift 2
            ;;
        -c|--coverage)
            COVERAGE=true
            shift
            ;;
        -v|--verbose)
            VERBOSE=true
            shift
            ;;
        -r|--race)
            RACE=true
            shift
            ;;
        -s|--short)
            SHORT=true
            shift
            ;;
        --no-cleanup)
            CLEANUP=false
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo ""
            echo "Options:"
            echo "  -t, --type TYPE      Test type: all, unit, integration, contract, performance, benchmark"
            echo "  -c, --coverage       Generate coverage report"
            echo "  -v, --verbose        Verbose output"
            echo "  -r, --race           Enable race detection"
            echo "  -s, --short          Run only short tests"
            echo "      --no-cleanup     Skip cleanup after tests"
            echo "  -h, --help          Show this help message"
            echo ""
            echo "Examples:"
            echo "  $0                   # Run all tests"
            echo "  $0 -t unit -c        # Run unit tests with coverage"
            echo "  $0 -t integration -v # Run integration tests verbosely"
            echo "  $0 -t benchmark      # Run benchmark tests"
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 1
            ;;
    esac
done

# Build test flags
TEST_FLAGS=""
if [[ "$VERBOSE" == "true" ]]; then
    TEST_FLAGS+=" -v"
fi
if [[ "$RACE" == "true" ]]; then
    TEST_FLAGS+=" -race"
fi
if [[ "$SHORT" == "true" ]]; then
    TEST_FLAGS+=" -short"
fi

# Coverage flags
COVERAGE_FLAGS=""
COVERAGE_FILE="coverage.out"
if [[ "$COVERAGE" == "true" ]]; then
    COVERAGE_FLAGS=" -covermode=atomic -coverprofile=$COVERAGE_FILE"
fi

# Function to print colored output
print_section() {
    echo -e "${BLUE}=== $1 ===${NC}"
}

print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

print_error() {
    echo -e "${RED}✗ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠ $1${NC}"
}

# Function to run tests with proper error handling
run_tests() {
    local test_path="$1"
    local description="$2"
    
    print_section "$description"
    
    if go test $TEST_FLAGS $COVERAGE_FLAGS $test_path; then
        print_success "$description completed successfully"
        return 0
    else
        print_error "$description failed"
        return 1
    fi
}

# Function to cleanup test artifacts
cleanup() {
    if [[ "$CLEANUP" == "true" ]]; then
        print_section "Cleaning up test artifacts"
        
        # Remove test databases and containers (if any remain)
        docker container prune -f --filter "label=testcontainers" 2>/dev/null || true
        
        # Clean up temporary files
        find . -name "*.test" -delete 2>/dev/null || true
        find . -name "coverage.out" -delete 2>/dev/null || true
        
        print_success "Cleanup completed"
    fi
}

# Trap to ensure cleanup on exit
trap cleanup EXIT

# Main execution
case "$TEST_TYPE" in
    "unit")
        run_tests "./test/unit/..." "Unit Tests"
        ;;
    "integration")
        if [[ "$SHORT" == "true" ]]; then
            print_warning "Integration tests skipped in short mode"
            exit 0
        fi
        
        # Check if Docker is available for TestContainers
        if ! docker info >/dev/null 2>&1; then
            print_error "Docker is required for integration tests but not available"
            exit 1
        fi
        
        run_tests "./test/integration/..." "Integration Tests"
        ;;
    "contract")
        run_tests "./test/contract/..." "Contract Tests"
        ;;
    "performance")
        if [[ "$SHORT" == "true" ]]; then
            print_warning "Performance tests skipped in short mode"
            exit 0
        fi
        
        run_tests "./test/performance/..." "Performance Tests"
        ;;
    "benchmark")
        print_section "Benchmark Tests"
        go test -bench=. -benchmem ./test/performance/... || {
            print_error "Benchmark tests failed"
            exit 1
        }
        print_success "Benchmark tests completed"
        ;;
    "all"|*)
        print_section "Running All Tests"
        
        # Run unit tests first (fast feedback)
        run_tests "./test/unit/..." "Unit Tests" || exit 1
        
        # Run contract tests
        run_tests "./test/contract/..." "Contract Tests" || exit 1
        
        # Skip long tests in short mode
        if [[ "$SHORT" == "false" ]]; then
            # Check Docker availability for integration tests
            if docker info >/dev/null 2>&1; then
                run_tests "./test/integration/..." "Integration Tests" || exit 1
                run_tests "./test/performance/..." "Performance Tests" || exit 1
            else
                print_warning "Docker not available, skipping integration and performance tests"
            fi
        else
            print_warning "Skipping integration and performance tests in short mode"
        fi
        ;;
esac

# Generate coverage report if requested
if [[ "$COVERAGE" == "true" && -f "$COVERAGE_FILE" ]]; then
    print_section "Generating Coverage Report"
    
    # Generate HTML coverage report
    go tool cover -html=$COVERAGE_FILE -o coverage.html
    
    # Display coverage summary
    COVERAGE_PCT=$(go tool cover -func=$COVERAGE_FILE | grep total | awk '{print $3}')
    
    echo "Coverage report generated:"
    echo "  - Text: $COVERAGE_FILE"
    echo "  - HTML: coverage.html"
    echo "  - Total Coverage: $COVERAGE_PCT"
    
    # Check coverage threshold (80%)
    COVERAGE_NUM=$(echo $COVERAGE_PCT | sed 's/%//')
    if (( $(echo "$COVERAGE_NUM >= 80" | bc -l) )); then
        print_success "Coverage threshold met: $COVERAGE_PCT"
    else
        print_warning "Coverage below threshold (80%): $COVERAGE_PCT"
    fi
fi

print_success "All tests completed successfully!"


