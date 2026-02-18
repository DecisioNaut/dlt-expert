# Deployment Patterns for dlt Pipelines

Guide to deploying dlt pipelines in production environments.

## Overview

dlt pipelines can run anywhere Python runs:
- **Airflow** - Orchestration with DAGs
- **Cloud Functions** - AWS Lambda, Google Cloud Functions, Azure Functions
- **Container Orchestration** - Kubernetes, Docker
- **Cron Jobs** - Traditional scheduled tasks
- **CI/CD Pipelines** - GitHub Actions, GitLab CI
- **Notebooks** - Jupyter, Google Colab

## Deployment Principles

1. **Environment-based configuration** - Use env vars, not hardcoded values
2. **Secrets management** - Never commit credentials
3. **Error handling** - Graceful failures with alerts
4. **Monitoring** - Track runs, errors, and performance
5. **Idempotency** - Safe to re-run on failure
6. **Testing** - Verify in staging before production

## Airflow Deployment

### Basic DAG

```python
# dags/dlt_pipeline_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import dlt

def run_dlt_pipeline():
    """Run dlt pipeline."""
    pipeline = dlt.pipeline(
        pipeline_name="airflow_pipeline",
        destination="bigquery",
        dataset_name="production"
    )
    
    from sources.github import github_source
    info = pipeline.run(github_source())
    
    # Return metrics for monitoring
    return info.load_packages[0].metrics

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    'github_sync',
    default_args=default_args,
    description='Sync GitHub data to BigQuery',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['dlt', 'github', 'production']
)

run_pipeline_task = PythonOperator(
    task_id='run_dlt_pipeline',
    python_callable=run_dlt_pipeline,
    dag=dag
)
```

### Advanced Airflow Pattern

```python
# dags/advanced_dlt_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.dates import days_ago
import dlt

def check_data_freshness(**context):
    """Verify latest data timestamp."""
    pipeline = dlt.pipeline(...)
    conn = pipeline.sql_client()
    
    result = conn.execute("""
        SELECT MAX(updated_at) as latest 
        FROM users
    """).fetchone()
    
    # Check if data is fresh (within last 24 hours)
    from datetime import datetime, timedelta
    latest = result[0]
    if latest < datetime.now() - timedelta(hours=24):
        raise ValueError("Data is stale!")
    
    return latest

def run_github_sync(**context):
    pipeline = dlt.pipeline(...)
    from sources.github import github_source
    info = pipeline.run(github_source())
    
    # Push metrics to XCom
    context['ti'].xcom_push(key='records_loaded', 
                           value=info.load_packages[0].metrics.get("records", 0))

def run_stripe_sync(**context):
    pipeline = dlt.pipeline(...)
    from sources.stripe import stripe_source
    info = pipeline.run(stripe_source())

def validate_data(**context):
    """Run data quality checks."""
    pipeline = dlt.pipeline(...)
    conn = pipeline.sql_client()
    
    # Check for duplicates
    dupes = conn.execute("""
        SELECT COUNT(*) FROM (
            SELECT user_id, COUNT(*) as cnt 
            FROM users 
            GROUP BY user_id 
            HAVING cnt > 1
        )
    """).fetchone()[0]
    
    if dupes > 0:
        raise ValueError(f"Found {dupes} duplicate users!")

with DAG(
    'data_pipeline',
    default_args={...},
    schedule_interval='@hourly',
    catchup=False
) as dag:
    
    # Run pipelines in parallel
    github_task = PythonOperator(
        task_id='sync_github',
        python_callable=run_github_sync
    )
    
    stripe_task = PythonOperator(
        task_id='sync_stripe',
        python_callable=run_stripe_sync
    )
    
    # Validate after both complete
    validate_task = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data
    )
    
    # Check freshness
    freshness_task = PythonOperator(
        task_id='check_freshness',
        python_callable=check_data_freshness
    )
    
    # Send success email
    success_email = EmailOperator(
        task_id='send_success_email',
        to='data-team@company.com',
        subject='Pipeline Success',
        html_content='<p>Data pipeline completed successfully</p>'
    )
    
    # Define dependencies
    [github_task, stripe_task] >> validate_task >> freshness_task >> success_email
```

## AWS Lambda Deployment

### Lambda Handler

```python
# lambda_function.py
import dlt
import logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    """AWS Lambda handler for dlt pipeline."""
    try:
        logger.info("Starting dlt pipeline")
        
        # Configure pipeline
        pipeline = dlt.pipeline(
            pipeline_name="lambda_pipeline",
            destination="redshift",
            dataset_name="production"
        )
        
        # Import and run source
        from sources.api import api_source
        info = pipeline.run(api_source())
        
        logger.info(f"Pipeline completed: {info}")
        
        return {
            'statusCode': 200,
            'body': {
                'message': 'Pipeline completed successfully',
                'records_loaded': info.load_packages[0].metrics.get("records", 0)
            }
        }
        
    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        
        # Send alert (SNS, CloudWatch, etc.)
        send_alert(f"Lambda pipeline failed: {e}")
        
        return {
            'statusCode': 500,
            'body': {'error': str(e)}
        }

def send_alert(message):
    """Send alert to SNS topic."""
    import boto3
    sns = boto3.client('sns')
    sns.publish(
        TopicArn='arn:aws:sns:region:account:pipeline-alerts',
        Message=message,
        Subject='dlt Pipeline Failure'
    )
```

### Lambda Deployment Package

```bash
# Create deployment package
mkdir lambda_package
cd lambda_package

# Install dependencies
pip install dlt -t .
pip install boto3 -t .  # Already in Lambda, but include for local testing

# Add your code
cp -r ../sources .
cp ../lambda_function.py .

# Create ZIP
zip -r ../lambda_function.zip .

# Upload to Lambda
aws lambda update-function-code \
    --function-name dlt-pipeline \
    --zip-file fileb://../lambda_function.zip
```

### Lambda Configuration

```yaml
# serverless.yml (Serverless Framework)
service: dlt-pipeline

provider:
  name: aws
  runtime: python3.11
  timeout: 900  # 15 minutes
  memorySize: 2048  # 2 GB
  environment:
    SOURCES__API__KEY: ${env:API_KEY}
    DESTINATION__REDSHIFT__CREDENTIALS: ${env:REDSHIFT_CREDS}

functions:
  pipeline:
    handler: lambda_function.lambda_handler
    events:
      - schedule: rate(1 hour)  # Run hourly
    vpc:  # If accessing VPC resources
      securityGroupIds:
        - sg-xxxxx
      subnetIds:
        - subnet-xxxxx
```

## Google Cloud Functions Deployment

```python
# main.py
import functions_framework
import dlt
import logging

@functions_framework.cloud_event
def run_pipeline(cloud_event):
    """Triggered by Pub/Sub or Cloud Scheduler."""
    try:
        logging.info("Starting dlt pipeline")
        
        pipeline = dlt.pipeline(
            pipeline_name="gcp_pipeline",
            destination="bigquery",
            dataset_name="production"
        )
        
        from sources.api import api_source
        info = pipeline.run(api_source())
        
        logging.info(f"Pipeline completed: {info}")
        return {'status': 'success'}
        
    except Exception as e:
        logging.error(f"Pipeline failed: {e}", exc_info=True)
        raise
```

Deploy:
```bash
gcloud functions deploy dlt-pipeline \
    --runtime python311 \
    --trigger-topic pipeline-trigger \
    --timeout 540s \
    --memory 2048MB \
    --set-env-vars SOURCES__API__KEY=xxx
```

## Kubernetes Deployment

### CronJob Configuration

```yaml
# k8s/dlt-cronjob.yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: dlt-pipeline
  namespace: data-pipelines
spec:
  schedule: "0 */4 * * *"  # Every 4 hours
  successfulJobsHistoryLimit: 3
  failedJobsHistoryLimit: 3
  concurrencyPolicy: Forbid  # Don't run if previous job still running
  jobTemplate:
    spec:
      backoffLimit: 3  # Retry up to 3 times
      template:
        spec:
          restartPolicy: Never
          containers:
          - name: dlt-pipeline
            image: myregistry/dlt-pipeline:latest
            command: ["python", "run_pipeline.py"]
            resources:
              requests:
                memory: "2Gi"
                cpu: "1000m"
              limits:
                memory: "4Gi"
                cpu: "2000m"
            env:
            - name: SOURCES__API__KEY
              valueFrom:
                secretKeyRef:
                  name: dlt-secrets
                  key: api-key
            - name: DESTINATION__BIGQUERY__CREDENTIALS
              valueFrom:
                secretKeyRef:
                  name: dlt-secrets
                  key: bigquery-creds
          imagePullSecrets:
          - name: registry-credentials
```

### Deployment Script

```python
# run_pipeline.py
import dlt
import logging
import sys

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

def main():
    try:
        logging.info("Starting pipeline")
        
        pipeline = dlt.pipeline(
            pipeline_name="k8s_pipeline",
            destination="bigquery",
            dataset_name="production"
        )
        
        from sources.api import api_source
        info = pipeline.run(api_source())
        
        logging.info(f"Pipeline completed successfully: {info}")
        sys.exit(0)
        
    except Exception as e:
        logging.error(f"Pipeline failed: {e}", exc_info=True)
        sys.exit(1)

if __name__ == "__main__":
    main()
```

## GitHub Actions Deployment

```yaml
# .github/workflows/dlt-pipeline.yml
name: DLT Pipeline

on:
  schedule:
    - cron: '0 */6 * * *'  # Every 6 hours
  workflow_dispatch:  # Manual trigger

jobs:
  run-pipeline:
    runs-on: ubuntu-latest
    
    steps:
    - name: Checkout code
      uses: actions/checkout@v3
    
    - name: Set up Python
      uses: actions/setup-python@v4
      with:
        python-version: '3.11'
    
    - name: Install dependencies
      run: |
        pip install dlt
        pip install -r requirements.txt
    
    - name: Run pipeline
      env:
        SOURCES__API__KEY: ${{ secrets.API_KEY }}
        DESTINATION__BIGQUERY__CREDENTIALS: ${{ secrets.BIGQUERY_CREDS }}
      run: |
        python run_pipeline.py
    
    - name: Notify on failure
      if: failure()
      uses: 8398a7/action-slack@v3
      with:
        status: ${{ job.status }}
        webhook_url: ${{ secrets.SLACK_WEBHOOK }}
```

## Configuration Management

### Environment Variables

```python
# config.py
import os
from typing import Optional

class Config:
    """Pipeline configuration from environment."""
    
    # Pipeline settings
    PIPELINE_NAME: str = os.getenv("PIPELINE_NAME", "default_pipeline")
    DESTINATION: str = os.getenv("DESTINATION", "duckdb")
    DATASET_NAME: str = os.getenv("DATASET_NAME", "production")
    
    # Source settings
    API_BASE_URL: str = os.getenv("API_BASE_URL", "https://api.example.com")
    API_KEY: Optional[str] = os.getenv("API_KEY")
    
    # Runtime settings
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO")
    ENABLE_METRICS: bool = os.getenv("ENABLE_METRICS", "true").lower() == "true"
    
    @classmethod
    def validate(cls):
        """Validate required config."""
        if not cls.API_KEY:
            raise ValueError("API_KEY environment variable required")
```

### Secrets Management

```python
# For AWS
import boto3

def get_secret(secret_name):
    """Retrieve secret from AWS Secrets Manager."""
    client = boto3.client('secretsmanager')
    response = client.get_secret_value(SecretId=secret_name)
    return response['SecretString']

# For GCP
from google.cloud import secretmanager

def get_gcp_secret(project_id, secret_id):
    """Retrieve secret from GCP Secret Manager."""
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode('UTF-8')

# For HashiCorp Vault
import hvac

def get_vault_secret(path):
    """Retrieve secret from Vault."""
    client = hvac.Client(url='https://vault.example.com')
    client.token = os.getenv('VAULT_TOKEN')
    secret = client.secrets.kv.v2.read_secret_version(path=path)
    return secret['data']['data']
```

## Monitoring and Alerting

### BuiltLogging

```python
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(f'pipeline_{datetime.now().strftime("%Y%m%d")}.log'),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

def run_pipeline():
    logger.info("Pipeline started")
    
    try:
        pipeline = dlt.pipeline(...)
        info = pipeline.run(source)
        
        # Log metrics
        logger.info(f"Records loaded: {info.load_packages[0].metrics.get('records', 0)}")
        logger.info(f"Duration: {info.load_packages[0].duration}")
        
    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        raise
```

### Metrics Collection

```python
# Using Prometheus metrics
from prometheus_client import Counter, Histogram, start_http_server

pipeline_runs = Counter('dlt_pipeline_runs_total', 'Total pipeline runs')
pipeline_failures = Counter('dlt_pipeline_failures_total', 'Total pipeline failures')
pipeline_duration = Histogram('dlt_pipeline_duration_seconds', 'Pipeline duration')
records_loaded = Counter('dlt_records_loaded_total', 'Total records loaded')

def run_monitored_pipeline():
    pipeline_runs.inc()
    
    with pipeline_duration.time():
        try:
            info = pipeline.run(source)
            records_loaded.inc(info.load_packages[0].metrics.get("records", 0))
        except Exception:
            pipeline_failures.inc()
            raise

# Start metrics server
start_http_server(8000)
```

## Best Practices

1. **Use environment variables** - Never hardcode configuration
2. **Implement retries** - Handle transient failures
3. **Monitor actively** - Track runs, errors, and performance
4. **Alert on failures** - Email, Slack, PagerDuty
5. **Test in staging** - Verify before production
6. **Version control everything** - Code, configs, schemas
7. **Document runbooks** - How to debug and recover
8. **Plan for scale** - Consider growth in data volume
9. **Secure credentials** - Use secrets managers
10. **Log structured data** - Enable easy analysis

## Deployment Checklist

- [ ] Configuration externalized (env vars)
- [ ] Secrets secured (not in code)
- [ ] Error handling implemented
- [ ] Logging configured
- [ ] Monitoring enabled
- [ ] Alerts configured
- [ ] Tested in staging
- [ ] Rollback plan documented
- [ ] Performance benchmarked
- [ ] Documentation updated
- [ ] Team notified
- [ ] Backup strategy in place

## Related References

- [BEST_PRACTICES.md](BEST_PRACTICES.md) - General best practices
- [AUTHENTICATION.md](AUTHENTICATION.md) - Secrets management
- [DESTINATIONS.md](DESTINATIONS.md) - Destination configuration
