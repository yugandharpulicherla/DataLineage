"""
Tests for the Python lineage extractor.
"""

import ast
import pytest
from pathlib import Path
from data_lineage_extractor.parsers.python_extractor import PythonLineageExtractor


class TestPythonLineageExtractor:
    """Test cases for PythonLineageExtractor."""
    
    def test_init(self):
        """Test extractor initialization."""
        extractor = PythonLineageExtractor()
        assert '.py' in extractor.supported_extensions
        assert 'pandas' in extractor.data_libraries
    
    def test_can_parse(self):
        """Test file parsing capability detection."""
        extractor = PythonLineageExtractor()
        
        # Should parse Python files
        assert extractor.can_parse(Path("test.py"))
        assert extractor.can_parse(Path("test.pyx"))
        
        # Should not parse non-Python files
        assert not extractor.can_parse(Path("test.sql"))
        assert not extractor.can_parse(Path("test.txt"))
    
    def test_extract_lineage_pandas_operations(self):
        """Test extracting lineage from pandas operations."""
        extractor = PythonLineageExtractor()
        
        python_content = """
import pandas as pd

# Read data
users_df = pd.read_csv('data/users.csv')
orders_df = pd.read_sql('SELECT * FROM orders', engine)

# Transform data
users_clean = users_df.dropna(subset=['email'])
orders_clean = orders_df[orders_df['status'] == 'completed']

# Save data
users_clean.to_csv('data/processed/users.csv')
orders_clean.to_sql('processed_orders', engine)
        """
        
        file_path = Path("test.py")
        graph = extractor.extract_lineage(file_path, python_content)
        
        # Should have nodes and relationships
        assert len(graph.nodes) > 0
        assert len(graph.relationships) > 0
        
        # Check for transformation nodes
        transform_nodes = graph.find_nodes_by_type("transformation")
        assert len(transform_nodes) > 0
    
    def test_extract_lineage_sql_operations(self):
        """Test extracting lineage from SQL operations."""
        extractor = PythonLineageExtractor()
        
        python_content = """
import pandas as pd

# SQL query
query = '''
SELECT 
    u.user_id,
    u.full_name,
    o.order_id,
    o.total_amount
FROM users u
JOIN orders o ON u.user_id = o.user_id
WHERE o.order_date >= '2023-01-01'
'''

# Execute query
result_df = pd.read_sql(query, engine)
        """
        
        file_path = Path("test.py")
        graph = extractor.extract_lineage(file_path, python_content)
        
        # Should have table nodes from SQL
        table_nodes = graph.find_nodes_by_type("table")
        assert len(table_nodes) > 0
        
        # Should have transformation nodes
        transform_nodes = graph.find_nodes_by_type("transformation")
        assert len(transform_nodes) > 0
    
    def test_extract_lineage_data_operations(self):
        """Test extracting lineage from data operations."""
        extractor = PythonLineageExtractor()
        
        python_content = """
import pandas as pd

# Read data
df = pd.read_csv('input.csv')

# Transform data
df['full_name'] = df['first_name'] + ' ' + df['last_name']
df['is_active'] = df['status'] == 'active'

# Filter data
active_users = df[df['is_active']]

# Save data
active_users.to_csv('output.csv')
        """
        
        file_path = Path("test.py")
        graph = extractor.extract_lineage(file_path, python_content)
        
        # Should have transformation nodes
        transform_nodes = graph.find_nodes_by_type("transformation")
        assert len(transform_nodes) > 0
    
    def test_extract_lineage_error_handling(self):
        """Test error handling for invalid Python code."""
        extractor = PythonLineageExtractor()
        
        # Invalid Python content
        python_content = "INVALID PYTHON SYNTAX !!!"
        
        file_path = Path("test.py")
        graph = extractor.extract_lineage(file_path, python_content)
        
        # Should still return a graph (possibly with error nodes)
        assert isinstance(graph, type(extractor.extract_lineage(Path("test.py"), "")))
        
        # Should have error nodes
        error_nodes = graph.find_nodes_by_type("error")
        assert len(error_nodes) > 0
    
    def test_is_data_operation(self):
        """Test data operation detection."""
        extractor = PythonLineageExtractor()
        
        # Create real AST call nodes
        read_code = 'pd.read_csv("test.csv")'
        write_code = 'df.to_csv("output.csv")'
        select_code = 'df.select("column")'
        
        read_call = ast.parse(read_code).body[0].value
        write_call = ast.parse(write_code).body[0].value
        select_call = ast.parse(select_code).body[0].value
        
        # These should return True for data operations
        assert extractor._is_data_operation(read_call)
        assert extractor._is_data_operation(write_call)
        assert extractor._is_data_operation(select_call)
    
    def test_is_data_library_function(self):
        """Test data library function detection."""
        extractor = PythonLineageExtractor()
        
        # Test data library functions
        assert extractor._is_data_library_function("pandas.read_csv")
        assert extractor._is_data_library_function("numpy.array")
        assert extractor._is_data_library_function("pyspark.sql")
        
        # Test non-data library functions
        assert not extractor._is_data_library_function("os.path")
        assert not extractor._is_data_library_function("json.loads")
    
    def test_contains_sql(self):
        """Test SQL detection in text."""
        extractor = PythonLineageExtractor()
        
        # Test SQL content
        assert extractor._contains_sql("SELECT * FROM users")
        assert extractor._contains_sql("INSERT INTO table VALUES")
        assert extractor._contains_sql("UPDATE users SET name = 'test'")
        
        # Test non-SQL content
        assert not extractor._contains_sql("print('Hello World')")
        assert not extractor._contains_sql("import pandas as pd")
    
    def test_extract_tables_from_sql(self):
        """Test table extraction from SQL."""
        extractor = PythonLineageExtractor()
        
        sql = """
        SELECT u.user_id, o.order_id
        FROM users u
        JOIN orders o ON u.user_id = o.user_id
        WHERE o.status = 'completed'
        """
        
        tables = extractor._extract_tables_from_sql(sql)
        assert "users" in tables
        assert "orders" in tables
    
    def test_parse_qualified_name(self):
        """Test parsing qualified names."""
        extractor = PythonLineageExtractor()
        
        # Test different qualified name formats
        table, schema, database = extractor._parse_qualified_name("table")
        assert table == "table"
        assert schema is None
        assert database is None
        
        table, schema, database = extractor._parse_qualified_name("schema.table")
        assert table == "table"
        assert schema == "schema"
        assert database is None
        
        table, schema, database = extractor._parse_qualified_name("database.schema.table")
        assert table == "table"
        assert schema == "schema"
        assert database == "database"
