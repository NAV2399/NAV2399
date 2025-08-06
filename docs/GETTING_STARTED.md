# Getting Started with E-Commerce Analytics Platform

Welcome to the comprehensive E-Commerce Analytics Platform! This guide will help you get up and running with the complete data engineering solution.

## 🚀 Quick Start

### Prerequisites

Before you begin, ensure you have the following installed on your system:

- **Docker** (version 20.10+)
- **Docker Compose** (version 2.0+)
- **Python** (version 3.8+)
- **Git**
- At least **8GB RAM** and **20GB free disk space**

### 1. Clone and Setup

```bash
# Clone the repository
git clone <repository-url>
cd ecommerce-analytics-platform

# Run the automated setup script
./scripts/setup.sh
```

The setup script will:
- ✅ Check prerequisites
- ✅ Create necessary directories
- ✅ Set up Python virtual environment
- ✅ Install dependencies
- ✅ Configure environment variables
- ✅ Pull Docker images
- ✅ Start all services
- ✅ Initialize the database
- ✅ Generate sample data

### 2. Verify Installation

After setup completes, verify that all services are running:

```bash
# Check service status
docker-compose ps

# View logs for any service
docker-compose logs [service-name]
```

### 3. Access the Platform

Once everything is running, you can access:

| Service | URL | Credentials |
|---------|-----|-------------|
| **Kafka UI** | http://localhost:8080 | None |
| **Airflow** | http://localhost:8081 | admin/admin |
| **Grafana** | http://localhost:3000 | admin/admin |
| **Jupyter Lab** | http://localhost:8888 | None |
| **MinIO Console** | http://localhost:9001 | minioadmin/minioadmin |
| **Prometheus** | http://localhost:9090 | None |
| **Spark Master** | http://localhost:8085 | None |

## 📚 Learning Path

### Week 1: Foundation
1. **Explore the Architecture**
   - Review the system architecture diagram
   - Understand data flow between components
   - Explore sample data in PostgreSQL

2. **Data Ingestion**
   - Learn about Kafka topics and partitions
   - Run the Kafka producer to generate streaming data
   - Monitor data flow in Kafka UI

3. **Basic Analysis**
   - Open Jupyter Lab and run the exploration notebook
   - Connect to PostgreSQL and query raw data
   - Understand the data model

### Week 2: Data Processing
1. **ETL Pipelines**
   - Study the ETL pipeline code
   - Run transformations using Spark
   - Understand dimensional modeling

2. **Data Quality**
   - Run data quality checks
   - Interpret quality reports
   - Set up quality monitoring

3. **Batch Processing**
   - Execute batch analytics jobs
   - Explore customer segmentation
   - Analyze product performance

### Week 3: Real-time Processing
1. **Stream Processing**
   - Start Spark streaming jobs
   - Monitor real-time analytics
   - Understand windowing and aggregations

2. **Workflow Orchestration**
   - Explore Airflow DAGs
   - Trigger manual pipeline runs
   - Monitor task execution

3. **Data Visualization**
   - Create Grafana dashboards
   - Set up alerts and notifications
   - Build custom visualizations

### Week 4: Advanced Topics
1. **Machine Learning Integration**
   - Implement recommendation systems
   - Build predictive models
   - Deploy ML pipelines

2. **Performance Optimization**
   - Tune Spark configurations
   - Optimize database queries
   - Scale the infrastructure

3. **Production Deployment**
   - Implement CI/CD pipelines
   - Set up monitoring and alerting
   - Plan for disaster recovery

## 🛠️ Common Tasks

### Starting and Stopping Services

```bash
# Start all services
docker-compose up -d

# Stop all services
docker-compose down

# Restart a specific service
docker-compose restart [service-name]

# View service logs
docker-compose logs -f [service-name]
```

### Running Data Pipelines

```bash
# Generate sample data
python scripts/data_generator.py

# Run ETL pipeline
python pipelines/transformation/etl_pipeline.py --step full

# Run batch analytics
python pipelines/processing/spark_batch.py --analysis all

# Run data quality checks
python pipelines/quality/data_quality.py
```

### Working with Kafka

```bash
# Start Kafka producer
python pipelines/ingestion/kafka_producer.py --mode stream

# Start Kafka consumer
python pipelines/ingestion/kafka_consumer.py --mode stream

# Create topics manually
python pipelines/ingestion/kafka_producer.py --create-topics
```

### Database Operations

```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U postgres -d ecommerce_dw

# Run SQL queries
\c ecommerce_dw
SELECT COUNT(*) FROM raw.transactions;
SELECT * FROM analytics.daily_sales_summary LIMIT 10;
```

## 🔧 Configuration

### Environment Variables

Key configuration options in `.env`:

```bash
# Database
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=ecommerce_dw
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Spark
SPARK_MASTER_URL=spark://localhost:7077

# Data Quality
DATA_QUALITY_THRESHOLD=0.85
```

### Scaling Configuration

To handle larger data volumes:

1. **Increase Spark Resources**
   ```yaml
   # In docker-compose.yml
   spark-worker:
     environment:
       - SPARK_WORKER_MEMORY=4G
       - SPARK_WORKER_CORES=4
   ```

2. **Add More Kafka Partitions**
   ```python
   # In kafka_producer.py
   NewTopic(name=topic_name, num_partitions=6, replication_factor=1)
   ```

3. **Optimize PostgreSQL**
   ```bash
   # Increase shared_buffers and work_mem
   docker exec -it postgres psql -U postgres -c "ALTER SYSTEM SET shared_buffers = '256MB';"
   ```

## 🚨 Troubleshooting

### Common Issues

1. **Services won't start**
   ```bash
   # Check available ports
   netstat -tulpn | grep :8080
   
   # Free up ports if needed
   sudo lsof -ti:8080 | xargs kill -9
   ```

2. **Out of memory errors**
   ```bash
   # Increase Docker memory limit
   # Docker Desktop: Settings > Resources > Memory > 8GB
   
   # Check system resources
   docker stats
   ```

3. **Database connection issues**
   ```bash
   # Wait for PostgreSQL to fully start
   docker-compose logs postgres
   
   # Test connection
   docker exec -it postgres pg_isready -U postgres
   ```

4. **Kafka connection errors**
   ```bash
   # Check Kafka health
   docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
   
   # Restart Kafka services
   docker-compose restart zookeeper kafka
   ```

### Getting Help

1. **Check Logs**
   ```bash
   # View all service logs
   docker-compose logs
   
   # Follow specific service logs
   docker-compose logs -f airflow-webserver
   ```

2. **Health Checks**
   ```bash
   # Run built-in health checks
   python scripts/health_check.py
   ```

3. **Community Support**
   - Check the issues section in the repository
   - Join our Discord/Slack community
   - Refer to the comprehensive documentation

## 📈 Next Steps

After completing the getting started guide:

1. **Customize for Your Use Case**
   - Modify data schemas for your business
   - Add new data sources
   - Create custom analytics

2. **Integrate with Your Systems**
   - Connect to existing databases
   - Set up API integrations
   - Implement custom connectors

3. **Scale for Production**
   - Deploy to cloud infrastructure
   - Implement proper security
   - Set up monitoring and alerting

4. **Contribute Back**
   - Share improvements with the community
   - Report bugs and suggest features
   - Help others learn data engineering

## 🎯 Learning Objectives Achieved

By completing this platform, you will have hands-on experience with:

- ✅ **Data Ingestion**: Kafka, streaming, batch processing
- ✅ **Data Storage**: PostgreSQL, MinIO, data lakes, warehouses
- ✅ **Data Processing**: Apache Spark, ETL/ELT pipelines
- ✅ **Data Quality**: Monitoring, validation, alerting
- ✅ **Workflow Orchestration**: Apache Airflow, DAGs
- ✅ **Data Visualization**: Grafana, Jupyter, dashboards
- ✅ **Monitoring**: Prometheus, system metrics
- ✅ **DevOps**: Docker, containerization, infrastructure as code

## 🤝 Contributing

We welcome contributions! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

---

**Happy Data Engineering! 🚀**

For questions or support, please reach out through our community channels.