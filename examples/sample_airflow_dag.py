"""
Sample Airflow DAG for data processing pipeline
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.amazon.aws.operators.s3 import S3FileTransformOperator

# Default arguments
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Create DAG
dag = DAG(
    'data_processing_pipeline',
    default_args=default_args,
    description='End-to-end data processing pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['data', 'etl', 'pipeline']
)

def extract_user_data():
    """Extract user data from source system"""
    import pandas as pd
    import psycopg2
    
    # Connect to source database
    conn = psycopg2.connect(
        host='source-db.example.com',
        database='users',
        user='etl_user',
        password='password'
    )
    
    # Extract data
    query = """
    SELECT 
        user_id,
        first_name,
        last_name,
        email,
        registration_date,
        last_login_date
    FROM users 
    WHERE updated_at >= CURRENT_DATE - INTERVAL '1 day'
    """
    
    df = pd.read_sql(query, conn)
    
    # Save to staging area
    df.to_parquet('/tmp/staging/users.parquet', index=False)
    
    conn.close()
    return 'User data extracted successfully'

def transform_user_data():
    """Transform user data"""
    import pandas as pd
    
    # Load data
    df = pd.read_parquet('/tmp/staging/users.parquet')
    
    # Data transformations
    df['full_name'] = df['first_name'] + ' ' + df['last_name']
    df['email_domain'] = df['email'].str.split('@').str[1]
    df['is_active'] = df['last_login_date'] >= (pd.Timestamp.now() - pd.Timedelta(days=30))
    
    # Save transformed data
    df.to_parquet('/tmp/transformed/users.parquet', index=False)
    
    return 'User data transformed successfully'

def load_user_data():
    """Load user data to target system"""
    import pandas as pd
    import psycopg2
    
    # Load transformed data
    df = pd.read_parquet('/tmp/transformed/users.parquet')
    
    # Connect to target database
    conn = psycopg2.connect(
        host='target-db.example.com',
        database='analytics',
        user='etl_user',
        password='password'
    )
    
    # Load data
    df.to_sql('dim_users', conn, if_exists='append', index=False)
    
    conn.close()
    return 'User data loaded successfully'

# Define tasks
extract_task = PythonOperator(
    task_id='extract_user_data',
    python_callable=extract_user_data,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform_user_data',
    python_callable=transform_user_data,
    dag=dag
)

load_task = PythonOperator(
    task_id='load_user_data',
    python_callable=load_user_data,
    dag=dag
)

# Data quality check
quality_check = SQLExecuteQueryOperator(
    task_id='data_quality_check',
    sql="""
    SELECT 
        COUNT(*) as total_records,
        COUNT(DISTINCT user_id) as unique_users,
        COUNT(CASE WHEN email IS NULL THEN 1 END) as null_emails
    FROM dim_users
    WHERE created_date = CURRENT_DATE
    """,
    dag=dag
)

# File operations
backup_task = BashOperator(
    task_id='backup_data',
    bash_command='cp /tmp/transformed/users.parquet /backup/users_{{ ds }}.parquet',
    dag=dag
)

# S3 operations
s3_upload = S3FileTransformOperator(
    task_id='upload_to_s3',
    source_s3_key='s3://data-lake/staging/users.parquet',
    dest_s3_key='s3://data-lake/processed/users.parquet',
    dag=dag
)

# Set task dependencies
extract_task >> transform_task >> load_task >> quality_check
load_task >> backup_task
load_task >> s3_upload
