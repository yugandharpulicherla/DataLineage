"""
Airflow lineage extractor for DAGs and tasks.
"""

import ast
import re
from typing import List, Dict, Any, Optional, Set, Tuple
from pathlib import Path
import logging

from .base import BaseLineageExtractor
from ..core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class AirflowLineageExtractor(BaseLineageExtractor):
    """Extractor for Airflow DAGs and tasks."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        super().__init__(config)
        self.include_task_dependencies = self.config.get('include_task_dependencies', True)
        self.include_data_sources = self.config.get('include_data_sources', True)
        self.include_operators = self.config.get('include_operators', True)
        
    def _get_supported_extensions(self) -> List[str]:
        """Return list of supported Airflow file extensions."""
        return ['.py']
    
    def extract_lineage(self, file_path: Path, content: str) -> LineageGraph:
        """
        Extract lineage from Airflow DAG files.
        
        Args:
            file_path: Path to the Airflow DAG file
            content: File content
            
        Returns:
            LineageGraph containing extracted lineage information
        """
        graph = LineageGraph()
        
        try:
            # Parse Python AST
            tree = ast.parse(content)
            visitor = AirflowASTVisitor(file_path, self.config)
            visitor.visit(tree)
            
            # Add nodes and relationships to graph
            for node in visitor.nodes:
                graph.add_node(node)
            
            for rel in visitor.relationships:
                graph.add_relationship(rel)
                
        except Exception as e:
            self.logger.error(f"Error extracting Airflow lineage from {file_path}: {str(e)}")
            # Add error node to graph
            error_node = LineageNode(
                id=f"error_{file_path.name}",
                name=f"Error in {file_path.name}",
                type="error",
                file_path=str(file_path),
                metadata={"error": str(e)}
            )
            graph.add_node(error_node)
        
        return graph


class AirflowASTVisitor(ast.NodeVisitor):
    """AST visitor for Airflow DAG analysis."""
    
    def __init__(self, file_path: Path, config: Dict[str, Any]):
        self.file_path = file_path
        self.config = config
        self.nodes: List[LineageNode] = []
        self.relationships: List[LineageRelationship] = []
        self.dag_name = None
        self.tasks = {}
        self.current_line = 0
        
    def visit_FunctionDef(self, node):
        """Visit function definitions to find DAG definitions."""
        if node.name == 'create_dag' or 'dag' in node.name.lower():
            self._analyze_dag_function(node)
        self.generic_visit(node)
    
    def visit_Assign(self, node):
        """Visit assignments to find DAG and task definitions."""
        self.current_line = node.lineno
        
        # Look for DAG assignments
        for target in node.targets:
            if isinstance(target, ast.Name):
                if target.id.upper() == 'DAG':
                    self._analyze_dag_assignment(node)
                elif 'task' in target.id.lower():
                    self._analyze_task_assignment(node, target.id)
        
        self.generic_visit(node)
    
    def _analyze_dag_function(self, node):
        """Analyze DAG creation function."""
        # Extract DAG name from function arguments or body
        dag_name = node.name
        
        # Look for DAG name in function body
        for stmt in node.body:
            if isinstance(stmt, ast.Assign):
                for target in stmt.targets:
                    if isinstance(target, ast.Name) and target.id == 'dag_id':
                        if isinstance(stmt.value, ast.Constant):
                            dag_name = stmt.value.value
                        break
        
        self.dag_name = dag_name
        
        # Create DAG node
        dag_node = LineageNode(
            id=f"dag_{dag_name}",
            name=dag_name,
            type="dag",
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "airflow_type": "dag",
                "extracted_from": "airflow"
            }
        )
        self.nodes.append(dag_node)
    
    def _analyze_dag_assignment(self, node):
        """Analyze DAG assignment."""
        # Extract DAG name from assignment
        dag_name = "unnamed_dag"
        
        if isinstance(node.value, ast.Call):
            # Look for dag_id argument
            for keyword in node.value.keywords:
                if keyword.arg == 'dag_id' and isinstance(keyword.value, ast.Constant):
                    dag_name = keyword.value.value
                    break
        
        self.dag_name = dag_name
        
        # Create DAG node
        dag_node = LineageNode(
            id=f"dag_{dag_name}",
            name=dag_name,
            type="dag",
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "airflow_type": "dag",
                "extracted_from": "airflow"
            }
        )
        self.nodes.append(dag_node)
    
    def _analyze_task_assignment(self, node, task_name):
        """Analyze task assignment."""
        if not self.dag_name:
            return
        
        # Extract task type and configuration
        task_type = "unknown"
        task_config = {}
        
        if isinstance(node.value, ast.Call):
            # Get task type from function name
            if isinstance(node.value.func, ast.Name):
                task_type = node.value.func.id
            elif isinstance(node.value.func, ast.Attribute):
                task_type = node.value.func.attr
            
            # Extract task configuration
            for keyword in node.value.keywords:
                if keyword.arg and isinstance(keyword.value, ast.Constant):
                    task_config[keyword.arg] = keyword.value.value
        
        # Create task node
        task_node = LineageNode(
            id=f"task_{self.dag_name}_{task_name}",
            name=task_name,
            type="task",
            file_path=str(self.file_path),
            line_number=node.lineno,
            metadata={
                "airflow_type": "task",
                "task_type": task_type,
                "dag_name": self.dag_name,
                "config": task_config,
                "extracted_from": "airflow"
            }
        )
        self.nodes.append(task_node)
        self.tasks[task_name] = task_node
        
        # Extract data sources and targets from task configuration
        self._extract_task_data_lineage(task_node, task_config)
    
    def _extract_task_data_lineage(self, task_node: LineageNode, task_config: Dict[str, Any]):
        """Extract data lineage from task configuration."""
        # Common data source/target patterns
        data_patterns = [
            'sql', 'query', 'table', 'dataset', 'bucket', 'path', 'file',
            'source', 'target', 'input', 'output', 'database', 'schema'
        ]
        
        for key, value in task_config.items():
            if any(pattern in key.lower() for pattern in data_patterns):
                if isinstance(value, str):
                    # Extract table/dataset names from SQL or paths
                    tables = self._extract_tables_from_string(value)
                    for table in tables:
                        self._create_data_node(table, task_node)
    
    def _extract_tables_from_string(self, text: str) -> List[str]:
        """Extract table names from SQL or file paths."""
        tables = set()
        
        # SQL patterns
        sql_patterns = [
            r'from\s+(\w+)',
            r'join\s+(\w+)',
            r'insert\s+into\s+(\w+)',
            r'update\s+(\w+)',
            r'create\s+table\s+(\w+)',
        ]
        
        for pattern in sql_patterns:
            matches = re.findall(pattern, text, re.IGNORECASE)
            tables.update(matches)
        
        # File path patterns
        path_patterns = [
            r'/([^/]+)\.(csv|parquet|json|avro)',
            r'gs://[^/]+/([^/]+)',
            r's3://[^/]+/([^/]+)',
        ]
        
        for pattern in path_patterns:
            matches = re.findall(pattern, text)
            tables.update(matches)
        
        return list(tables)
    
    def _create_data_node(self, table_name: str, task_node: LineageNode):
        """Create a data node and relationship to task."""
        data_node = LineageNode(
            id=f"data_{table_name}",
            name=table_name,
            type="table",
            file_path=str(self.file_path),
            metadata={
                "airflow_type": "data",
                "extracted_from": "airflow"
            }
        )
        self.nodes.append(data_node)
        
        # Create relationship
        rel = LineageRelationship(
            id=f"rel_{data_node.id}_{task_node.id}",
            source_id=data_node.id,
            target_id=task_node.id,
            relationship_type="transformation",
            transformation_type="airflow_task",
            metadata={"extracted_from": "airflow"}
        )
        self.relationships.append(rel)
    
    def visit_Call(self, node):
        """Visit function calls to find task dependencies."""
        if isinstance(node.func, ast.Attribute):
            # Look for task dependency patterns
            if node.func.attr in ['set_upstream', 'set_downstream', '>>', '<<']:
                self._analyze_task_dependency(node)
        
        self.generic_visit(node)
    
    def _analyze_task_dependency(self, node):
        """Analyze task dependency relationships."""
        if not self.tasks:
            return
        
        # Extract task names from dependency calls
        task_names = []
        
        # Get the task being called on
        if isinstance(node.func.value, ast.Name):
            task_names.append(node.func.value.id)
        
        # Get arguments
        for arg in node.args:
            if isinstance(arg, ast.Name):
                task_names.append(arg.id)
        
        # Create relationships between tasks
        if len(task_names) >= 2:
            source_task = self.tasks.get(task_names[0])
            target_task = self.tasks.get(task_names[1])
            
            if source_task and target_task:
                rel = LineageRelationship(
                    id=f"rel_{source_task.id}_{target_task.id}",
                    source_id=source_task.id,
                    target_id=target_task.id,
                    relationship_type="dependency",
                    transformation_type="airflow_dependency",
                    metadata={"extracted_from": "airflow"}
                )
                self.relationships.append(rel)
