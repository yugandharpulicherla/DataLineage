"""
Test cases for AirflowLineageExtractor.
"""

import pytest
from pathlib import Path
from data_lineage_extractor.parsers.airflow_extractor import AirflowLineageExtractor


class TestAirflowLineageExtractor:
    """Test cases for AirflowLineageExtractor."""
    
    def test_init(self):
        """Test extractor initialization."""
        extractor = AirflowLineageExtractor()
        assert extractor.include_task_dependencies == True
        assert extractor.include_data_sources == True
        assert extractor.include_operators == True
        assert '.py' in extractor.supported_extensions
    
    def test_can_parse(self):
        """Test file parsing capability detection."""
        extractor = AirflowLineageExtractor()
        
        # Should parse supported files
        assert extractor.can_parse(Path("dag.py"))
        assert extractor.can_parse(Path("pipeline.py"))
        
        # Should not parse non-supported files
        assert not extractor.can_parse(Path("test.txt"))
        assert not extractor.can_parse(Path("data.csv"))
    
    def test_extract_dag_lineage(self):
        """Test extracting lineage from Airflow DAG files."""
        extractor = AirflowLineageExtractor()
        
        dag_content = '''
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'data_team',
    'start_date': datetime(2024, 1, 1),
}

dag = DAG(
    'test_pipeline',
    default_args=default_args,
    schedule_interval='@daily'
)

def extract_data():
    return "Data extracted"

def transform_data():
    return "Data transformed"

def load_data():
    return "Data loaded"

extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_data,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag
)

load_task = PythonOperator(
    task_id='load_data',
    python_callable=load_data,
    dag=dag
)

extract_task >> transform_task >> load_task
'''
        
        file_path = Path("test_dag.py")
        graph = extractor.extract_lineage(file_path, dag_content)
        
        # Should have DAG and task nodes
        dag_nodes = graph.find_nodes_by_type("dag")
        task_nodes = graph.find_nodes_by_type("task")
        
        assert len(dag_nodes) > 0
        assert len(task_nodes) > 0
        
        # Should have relationships
        assert len(graph.relationships) > 0
    
    def test_extract_task_dependencies(self):
        """Test extracting task dependencies."""
        extractor = AirflowLineageExtractor()
        
        dag_content = '''
from airflow import DAG
from airflow.operators.python import PythonOperator

dag = DAG('test_dag')

task1 = PythonOperator(task_id='task1', python_callable=lambda: None, dag=dag)
task2 = PythonOperator(task_id='task2', python_callable=lambda: None, dag=dag)
task3 = PythonOperator(task_id='task3', python_callable=lambda: None, dag=dag)

task1 >> task2 >> task3
'''
        
        file_path = Path("test_dependencies.py")
        graph = extractor.extract_lineage(file_path, dag_content)
        
        # Should have task nodes
        task_nodes = graph.find_nodes_by_type("task")
        assert len(task_nodes) >= 3
        
        # Should have dependency relationships
        dependency_rels = [rel for rel in graph.relationships.values() 
                          if rel.relationship_type == "dependency"]
        assert len(dependency_rels) > 0
    
    def test_extract_data_sources(self):
        """Test extracting data sources from task configurations."""
        extractor = AirflowLineageExtractor()
        
        dag_content = '''
from airflow import DAG
from airflow.operators.python import PythonOperator

dag = DAG('test_dag')

def process_data():
    # Process data from database
    query = "SELECT * FROM users WHERE status = 'active'"
    # Process data from file
    file_path = "/data/input.csv"
    return "Data processed"

task = PythonOperator(
    task_id='process_data',
    python_callable=process_data,
    dag=dag
)
'''
        
        file_path = Path("test_data_sources.py")
        graph = extractor.extract_lineage(file_path, dag_content)
        
        # Should have data nodes
        data_nodes = graph.find_nodes_by_type("table")
        assert len(data_nodes) > 0
        
        # Should have relationships
        assert len(graph.relationships) > 0
    
    def test_extract_operators(self):
        """Test extracting different operator types."""
        extractor = AirflowLineageExtractor()
        
        dag_content = '''
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.sql import SQLExecuteQueryOperator

dag = DAG('test_dag')

python_task = PythonOperator(
    task_id='python_task',
    python_callable=lambda: None,
    dag=dag
)

bash_task = BashOperator(
    task_id='bash_task',
    bash_command='echo "Hello World"',
    dag=dag
)

sql_task = SQLExecuteQueryOperator(
    task_id='sql_task',
    sql='SELECT * FROM users',
    dag=dag
)
'''
        
        file_path = Path("test_operators.py")
        graph = extractor.extract_lineage(file_path, dag_content)
        
        # Should have task nodes
        task_nodes = graph.find_nodes_by_type("task")
        assert len(task_nodes) >= 3
        
        # Check task types
        task_types = [node.metadata.get("task_type") for node in task_nodes]
        assert "PythonOperator" in task_types
        assert "BashOperator" in task_types
        assert "SQLExecuteQueryOperator" in task_types
    
    def test_extract_comprehensive_dag(self):
        """Test extracting lineage from comprehensive DAG."""
        extractor = AirflowLineageExtractor()
        
        # Read the comprehensive example file
        example_file = Path("examples/sample_airflow_dag.py")
        if example_file.exists():
            with open(example_file, 'r') as f:
                content = f.read()
            
            graph = extractor.extract_lineage(example_file, content)
            
            # Should have DAG and task nodes
            dag_nodes = graph.find_nodes_by_type("dag")
            task_nodes = graph.find_nodes_by_type("task")
            
            assert len(dag_nodes) > 0
            assert len(task_nodes) > 0
            
            # Should have relationships
            assert len(graph.relationships) > 0
    
    def test_extract_error_handling(self):
        """Test error handling for invalid files."""
        extractor = AirflowLineageExtractor()
        
        # Invalid Python content
        invalid_python = '''
def invalid_function():
    return invalid_syntax_here
'''
        
        file_path = Path("test_invalid.py")
        graph = extractor.extract_lineage(file_path, invalid_python)
        
        # Should have error node
        error_nodes = graph.find_nodes_by_type("error")
        assert len(error_nodes) > 0
    
    def test_extract_table_references(self):
        """Test extracting table references from strings."""
        extractor = AirflowLineageExtractor()
        
        # Test SQL patterns
        sql_text = "SELECT * FROM users JOIN orders ON users.id = orders.user_id"
        tables = extractor._extract_tables_from_string(sql_text)
        assert "users" in tables
        assert "orders" in tables
        
        # Test file path patterns
        path_text = "s3://bucket/data/file.parquet"
        tables = extractor._extract_tables_from_string(path_text)
        assert "file" in tables
    
    def test_extract_task_configurations(self):
        """Test extracting task configurations."""
        extractor = AirflowLineageExtractor()
        
        dag_content = '''
from airflow import DAG
from airflow.operators.python import PythonOperator

dag = DAG('test_dag')

task = PythonOperator(
    task_id='test_task',
    python_callable=lambda: None,
    op_kwargs={'param1': 'value1', 'param2': 'value2'},
    dag=dag
)
'''
        
        file_path = Path("test_config.py")
        graph = extractor.extract_lineage(file_path, dag_content)
        
        # Should have task node with configuration
        task_nodes = graph.find_nodes_by_type("task")
        assert len(task_nodes) > 0
        
        # Check configuration metadata
        task_node = task_nodes[0]
        assert "config" in task_node.metadata
        assert "param1" in task_node.metadata["config"]
        assert "param2" in task_node.metadata["config"]
