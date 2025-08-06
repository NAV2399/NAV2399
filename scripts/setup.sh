#!/bin/bash

# E-Commerce Analytics Platform Setup Script
# This script sets up the complete data engineering environment

set -e  # Exit on any error

echo "🚀 Setting up E-Commerce Analytics Platform..."

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

print_header() {
    echo -e "\n${BLUE}=== $1 ===${NC}\n"
}

# Check if Docker is installed
check_docker() {
    print_header "Checking Prerequisites"
    
    if ! command -v docker &> /dev/null; then
        print_error "Docker is not installed. Please install Docker first."
        exit 1
    fi
    
    if ! command -v docker-compose &> /dev/null; then
        print_error "Docker Compose is not installed. Please install Docker Compose first."
        exit 1
    fi
    
    print_status "Docker and Docker Compose are installed ✓"
}

# Check if Python is installed
check_python() {
    if ! command -v python3 &> /dev/null; then
        print_error "Python 3 is not installed. Please install Python 3.8+ first."
        exit 1
    fi
    
    python_version=$(python3 -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
    print_status "Python $python_version is installed ✓"
}

# Create necessary directories
setup_directories() {
    print_header "Setting up Directories"
    
    directories=(
        "data"
        "logs"
        "monitoring/grafana/dashboards"
        "monitoring/grafana/datasources"
        "airflow/logs"
        "notebooks/output"
    )
    
    for dir in "${directories[@]}"; do
        if [ ! -d "$dir" ]; then
            mkdir -p "$dir"
            print_status "Created directory: $dir"
        fi
    done
}

# Set up Python virtual environment
setup_python_env() {
    print_header "Setting up Python Environment"
    
    if [ ! -d "venv" ]; then
        python3 -m venv venv
        print_status "Created Python virtual environment"
    fi
    
    source venv/bin/activate
    pip install --upgrade pip
    pip install -r requirements.txt
    print_status "Installed Python dependencies ✓"
}

# Create environment file
create_env_file() {
    print_header "Creating Environment Configuration"
    
    if [ ! -f ".env" ]; then
        cat > .env << EOF
# Database Configuration
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=ecommerce_dw
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# MinIO Configuration
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin

# Spark Configuration
SPARK_MASTER_URL=spark://localhost:7077

# Airflow Configuration
AIRFLOW_HOME=/workspace/airflow
AIRFLOW__CORE__EXECUTOR=LocalExecutor
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://postgres:postgres@localhost:5432/airflow

# Monitoring Configuration
PROMETHEUS_URL=http://localhost:9090
GRAFANA_URL=http://localhost:3000
GRAFANA_ADMIN_PASSWORD=admin

# Application Configuration
DATA_QUALITY_THRESHOLD=0.85
PIPELINE_SCHEDULE=0 2 * * *
LOG_LEVEL=INFO
EOF
        print_status "Created .env file ✓"
    else
        print_status "Environment file already exists ✓"
    fi
}

# Create Grafana datasources configuration
setup_grafana_datasources() {
    print_header "Setting up Grafana Datasources"
    
    cat > monitoring/grafana/datasources/datasources.yml << EOF
apiVersion: 1

datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: true

  - name: PostgreSQL
    type: postgres
    access: proxy
    url: postgres:5432
    database: ecommerce_dw
    user: postgres
    secureJsonData:
      password: postgres
    jsonData:
      sslmode: disable
      maxOpenConns: 0
      maxIdleConns: 2
      connMaxLifetime: 14400
    editable: true
EOF
    
    print_status "Created Grafana datasources configuration ✓"
}

# Create sample Grafana dashboard
setup_grafana_dashboards() {
    print_header "Setting up Grafana Dashboards"
    
    cat > monitoring/grafana/dashboards/dashboard.yml << EOF
apiVersion: 1

providers:
  - name: 'default'
    orgId: 1
    folder: ''
    type: file
    disableDeletion: false
    updateIntervalSeconds: 10
    allowUiUpdates: true
    options:
      path: /etc/grafana/provisioning/dashboards
EOF
    
    # Create a sample dashboard JSON
    cat > monitoring/grafana/dashboards/ecommerce_overview.json << 'EOF'
{
  "dashboard": {
    "id": null,
    "title": "E-Commerce Analytics Overview",
    "tags": ["ecommerce", "analytics"],
    "timezone": "browser",
    "panels": [
      {
        "id": 1,
        "title": "Daily Transactions",
        "type": "stat",
        "targets": [
          {
            "expr": "sum(daily_transactions_total)",
            "refId": "A"
          }
        ],
        "gridPos": {"h": 8, "w": 12, "x": 0, "y": 0}
      },
      {
        "id": 2,
        "title": "Revenue Trend",
        "type": "graph",
        "targets": [
          {
            "expr": "sum(daily_revenue_total)",
            "refId": "A"
          }
        ],
        "gridPos": {"h": 8, "w": 12, "x": 12, "y": 0}
      }
    ],
    "time": {"from": "now-24h", "to": "now"},
    "refresh": "5m"
  }
}
EOF
    
    print_status "Created Grafana dashboards configuration ✓"
}

# Pull Docker images
pull_docker_images() {
    print_header "Pulling Docker Images"
    
    images=(
        "confluentinc/cp-zookeeper:7.4.0"
        "confluentinc/cp-kafka:7.4.0"
        "provectuslabs/kafka-ui:latest"
        "postgres:15"
        "minio/minio:latest"
        "bitnami/spark:3.5"
        "apache/airflow:2.7.3"
        "prom/prometheus:latest"
        "grafana/grafana:latest"
        "jupyter/pyspark-notebook:latest"
    )
    
    for image in "${images[@]}"; do
        print_status "Pulling $image..."
        docker pull "$image"
    done
    
    print_status "All Docker images pulled ✓"
}

# Start services
start_services() {
    print_header "Starting Services"
    
    # Start core services first
    docker-compose up -d zookeeper kafka postgres minio
    print_status "Started core services (Kafka, PostgreSQL, MinIO)"
    
    # Wait for services to be ready
    print_status "Waiting for services to initialize..."
    sleep 30
    
    # Start processing services
    docker-compose up -d spark-master spark-worker
    print_status "Started Spark cluster"
    
    # Start monitoring services
    docker-compose up -d prometheus grafana
    print_status "Started monitoring services"
    
    # Start Airflow services
    docker-compose up -d airflow-webserver airflow-scheduler
    print_status "Started Airflow services"
    
    # Start additional services
    docker-compose up -d kafka-ui jupyter
    print_status "Started UI services"
    
    print_status "All services started ✓"
}

# Initialize database
init_database() {
    print_header "Initializing Database"
    
    # Wait for PostgreSQL to be ready
    print_status "Waiting for PostgreSQL to be ready..."
    sleep 10
    
    # The database initialization will happen automatically via the init.sql script
    print_status "Database initialization completed ✓"
}

# Generate sample data
generate_sample_data() {
    print_header "Generating Sample Data"
    
    source venv/bin/activate
    python scripts/data_generator.py
    print_status "Sample data generated ✓"
}

# Run health checks
run_health_checks() {
    print_header "Running Health Checks"
    
    services=(
        "http://localhost:8080:Kafka UI"
        "http://localhost:5432:PostgreSQL"
        "http://localhost:9000:MinIO"
        "http://localhost:8085:Spark Master"
        "http://localhost:8081:Airflow"
        "http://localhost:9090:Prometheus"
        "http://localhost:3000:Grafana"
        "http://localhost:8888:Jupyter"
    )
    
    for service in "${services[@]}"; do
        url=$(echo "$service" | cut -d: -f1-2)
        name=$(echo "$service" | cut -d: -f3)
        
        if curl -s "$url" > /dev/null 2>&1; then
            print_status "$name is healthy ✓"
        else
            print_warning "$name might not be ready yet"
        fi
    done
}

# Print access information
print_access_info() {
    print_header "Access Information"
    
    echo -e "${GREEN}🎉 Setup completed successfully!${NC}\n"
    echo "You can now access the following services:"
    echo ""
    echo -e "${BLUE}Data Services:${NC}"
    echo "  • Kafka UI:         http://localhost:8080"
    echo "  • MinIO Console:    http://localhost:9001 (admin/minioadmin)"
    echo "  • PostgreSQL:       localhost:5432 (postgres/postgres)"
    echo ""
    echo -e "${BLUE}Processing Services:${NC}"
    echo "  • Spark Master UI:  http://localhost:8085"
    echo "  • Airflow:          http://localhost:8081 (admin/admin)"
    echo "  • Jupyter Lab:      http://localhost:8888"
    echo ""
    echo -e "${BLUE}Monitoring Services:${NC}"
    echo "  • Prometheus:       http://localhost:9090"
    echo "  • Grafana:          http://localhost:3000 (admin/admin)"
    echo ""
    echo -e "${BLUE}Next Steps:${NC}"
    echo "  1. Visit Airflow to trigger the daily pipeline"
    echo "  2. Check Kafka UI to see streaming data"
    echo "  3. Explore Jupyter notebooks for analysis"
    echo "  4. Monitor the system via Grafana dashboards"
    echo ""
    echo -e "${GREEN}Happy Data Engineering! 🚀${NC}"
}

# Main execution
main() {
    print_header "E-Commerce Analytics Platform Setup"
    
    check_docker
    check_python
    setup_directories
    setup_python_env
    create_env_file
    setup_grafana_datasources
    setup_grafana_dashboards
    pull_docker_images
    start_services
    init_database
    generate_sample_data
    
    print_status "Waiting for all services to be fully ready..."
    sleep 30
    
    run_health_checks
    print_access_info
}

# Handle script interruption
trap 'print_error "Setup interrupted"; exit 1' INT TERM

# Run main function
main "$@"