"""
Tests for the SQL lineage extractor.
"""

import pytest
from pathlib import Path
from data_lineage_extractor.parsers.sql_extractor import SQLLineageExtractor


class TestSQLLineageExtractor:
    """Test cases for SQLLineageExtractor."""
    
    def test_init(self):
        """Test extractor initialization."""
        extractor = SQLLineageExtractor()
        assert extractor.dialect == 'spark'
        assert '.sql' in extractor.supported_extensions
    
    def test_can_parse(self):
        """Test file parsing capability detection."""
        extractor = SQLLineageExtractor()
        
        # Should parse SQL files
        assert extractor.can_parse(Path("test.sql"))
        assert extractor.can_parse(Path("test.sqlx"))
        assert extractor.can_parse(Path("test.hql"))
        
        # Should not parse non-SQL files
        assert not extractor.can_parse(Path("test.py"))
        assert not extractor.can_parse(Path("test.txt"))
    
    def test_extract_lineage_simple_select(self):
        """Test extracting lineage from a simple SELECT statement."""
        extractor = SQLLineageExtractor()

        sql_content = """
        SELECT
            user_id,
            first_name,
            last_name,
            email
        FROM raw.users
        WHERE status = 'active'
        """

        file_path = Path("test.sql")
        graph = extractor.extract_lineage(file_path, sql_content)

        # Should have nodes (source table)
        assert len(graph.nodes) > 0
        # For SELECT-only queries, there are no relationships
        # (relationships are created for INSERT/UPDATE/DELETE operations)
        
        # Check for table node
        table_nodes = graph.find_nodes_by_type("table")
        assert len(table_nodes) > 0
        
        # Check for column nodes
        column_nodes = graph.find_nodes_by_type("column")
        assert len(column_nodes) > 0
    
    def test_extract_lineage_insert(self):
        """Test extracting lineage from an INSERT statement."""
        extractor = SQLLineageExtractor()
        
        sql_content = """
        INSERT INTO dim.users (user_id, full_name, email)
        SELECT 
            id,
            CONCAT(first_name, ' ', last_name),
            email
        FROM raw.users
        WHERE email IS NOT NULL
        """
        
        file_path = Path("test.sql")
        graph = extractor.extract_lineage(file_path, sql_content)
        
        # Should have source and target tables
        table_nodes = graph.find_nodes_by_type("table")
        assert len(table_nodes) >= 2  # At least source and target
        
        # Should have relationships
        assert len(graph.relationships) > 0
    
    def test_extract_lineage_join(self):
        """Test extracting lineage from a JOIN statement."""
        extractor = SQLLineageExtractor()
        
        sql_content = """
        SELECT 
            u.user_id,
            u.full_name,
            o.order_id,
            o.total_amount
        FROM dim.users u
        JOIN fact.orders o ON u.user_id = o.user_id
        WHERE o.order_date >= '2023-01-01'
        """
        
        file_path = Path("test.sql")
        graph = extractor.extract_lineage(file_path, sql_content)
        
        # Should have multiple table nodes
        table_nodes = graph.find_nodes_by_type("table")
        assert len(table_nodes) >= 2
        
        # For JOIN queries, there are no explicit relationships
        # (JOIN is a read operation, not a data transformation)
        # The relationship is implicit in the query structure
    
    def test_extract_lineage_create_table(self):
        """Test extracting lineage from a CREATE TABLE statement."""
        extractor = SQLLineageExtractor()
        
        sql_content = """
        CREATE TABLE staging.users (
            user_id INTEGER,
            first_name VARCHAR(50),
            last_name VARCHAR(50),
            email VARCHAR(100)
        )
        """
        
        file_path = Path("test.sql")
        graph = extractor.extract_lineage(file_path, sql_content)
        
        # Should have table node
        table_nodes = graph.find_nodes_by_type("table")
        assert len(table_nodes) > 0
        
        # Should have column nodes
        column_nodes = graph.find_nodes_by_type("column")
        assert len(column_nodes) > 0
    
    def test_extract_lineage_with_schema(self):
        """Test extracting lineage with schema information."""
        extractor = SQLLineageExtractor()
        
        sql_content = """
        SELECT 
            u.user_id,
            u.full_name
        FROM public.users u
        JOIN public.orders o ON u.user_id = o.user_id
        """
        
        file_path = Path("test.sql")
        graph = extractor.extract_lineage(file_path, sql_content)
        
        # Check for schema information in nodes
        for node in graph.nodes.values():
            if node.type == "table" and "users" in node.name:
                assert node.schema == "public"
    
    def test_extract_lineage_error_handling(self):
        """Test error handling for invalid SQL."""
        extractor = SQLLineageExtractor()
        
        # Invalid SQL content
        sql_content = "INVALID SQL SYNTAX !!!"
        
        file_path = Path("test.sql")
        graph = extractor.extract_lineage(file_path, sql_content)
        
        # Should still return a graph (possibly with error nodes)
        assert isinstance(graph, type(extractor.extract_lineage(Path("test.sql"), "")))
    
    def test_normalize_identifier(self):
        """Test identifier normalization."""
        extractor = SQLLineageExtractor()
        
        # Test quoted identifiers
        assert extractor._normalize_identifier('"TableName"') == "tablename"
        assert extractor._normalize_identifier("`TableName`") == "tablename"
        assert extractor._normalize_identifier("'TableName'") == "tablename"
        
        # Test unquoted identifiers
        assert extractor._normalize_identifier("TableName") == "tablename"
        assert extractor._normalize_identifier("table_name") == "table_name"
    
    def test_parse_qualified_name(self):
        """Test parsing qualified names."""
        extractor = SQLLineageExtractor()
        
        # Test different qualified name formats
        database, schema, table = extractor._parse_qualified_name("table")
        assert table == "table"
        assert schema is None
        assert database is None
        
        database, schema, table = extractor._parse_qualified_name("schema.table")
        assert table == "table"
        assert schema == "schema"
        assert database is None
        
        database, schema, table = extractor._parse_qualified_name("database.schema.table")
        assert table == "table"
        assert schema == "schema"
        assert database == "database"
        
        # Test with more than 3 parts
        database, schema, table = extractor._parse_qualified_name("db1.db2.schema.table")
        assert table == "table"
        assert schema == "schema"
        assert database == "db1"
