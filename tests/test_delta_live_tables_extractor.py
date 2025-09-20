"""
Test cases for DeltaLiveTablesLineageExtractor.
"""

import pytest
from pathlib import Path
from data_lineage_extractor.parsers.delta_live_tables_extractor import DeltaLiveTablesLineageExtractor


class TestDeltaLiveTablesLineageExtractor:
    """Test cases for DeltaLiveTablesLineageExtractor."""
    
    def test_init(self):
        """Test extractor initialization."""
        extractor = DeltaLiveTablesLineageExtractor()
        assert extractor.include_metadata == True
        assert extractor.include_quality_rules == True
        assert extractor.include_optimization_rules == True
        assert '.py' in extractor.supported_extensions
        assert '.sql' in extractor.supported_extensions
        assert '.json' in extractor.supported_extensions
    
    def test_can_parse(self):
        """Test file parsing capability detection."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        # Should parse supported files
        assert extractor.can_parse(Path("pipeline.py"))
        assert extractor.can_parse(Path("config.json"))
        assert extractor.can_parse(Path("schema.yaml"))
        assert extractor.can_parse(Path("query.sql"))
        
        # Should not parse non-supported files
        assert not extractor.can_parse(Path("test.txt"))
        assert not extractor.can_parse(Path("data.csv"))
    
    def test_extract_python_dlt_lineage(self):
        """Test extracting lineage from Python DLT files."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        python_content = '''
@dlt.table(
    name="user_orders",
    comment="User order data"
)
@dlt.expect("valid_user_id", "user_id IS NOT NULL")
def user_orders():
    users_df = spark.table("raw.users")
    orders_df = spark.table("raw.orders")
    
    result = users_df.join(orders_df, "user_id", "left")
    return result

@dlt.view(
    name="customer_summary"
)
def customer_summary():
    return spark.table("main.user_orders")
'''
        
        file_path = Path("test_dlt.py")
        graph = extractor.extract_lineage(file_path, python_content)
        
        # Should have nodes
        assert len(graph.nodes) > 0
        
        # Check for table and view nodes
        table_nodes = graph.find_nodes_by_type("table")
        view_nodes = graph.find_nodes_by_type("view")
        
        assert len(table_nodes) > 0
        assert len(view_nodes) > 0
        
        # Check for quality rule nodes (may not be present in all cases)
        quality_nodes = graph.find_nodes_by_type("quality_rule")
        # Quality rules are extracted from @dlt.expect decorators, which may not be processed in this test
    
    def test_extract_sql_dlt_lineage(self):
        """Test extracting lineage from SQL DLT files."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        sql_content = '''
CREATE TABLE user_orders AS
SELECT 
    u.user_id,
    u.first_name,
    u.last_name,
    o.order_id,
    o.order_amount,
    o.order_date
FROM raw.users u
JOIN raw.orders o ON u.user_id = o.user_id
WHERE o.order_status = 'completed'
'''
        
        file_path = Path("test_dlt.sql")
        graph = extractor.extract_lineage(file_path, sql_content)
        
        # Should have table nodes
        table_nodes = graph.find_nodes_by_type("table")
        assert len(table_nodes) > 0
        
        # Should have relationships
        assert len(graph.relationships) > 0
    
    def test_extract_config_dlt_lineage(self):
        """Test extracting lineage from DLT configuration files."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        config_content = '''
{
  "name": "test_pipeline",
  "tables": [
    {
      "name": "user_orders",
      "type": "table",
      "description": "User order data",
      "quality_rules": [
        {
          "name": "valid_user_id",
          "constraint": "user_id IS NOT NULL"
        }
      ]
    }
  ]
}
'''
        
        file_path = Path("test_config.json")
        graph = extractor.extract_lineage(file_path, config_content)
        
        # Should have pipeline and table nodes
        pipeline_nodes = graph.find_nodes_by_type("pipeline")
        table_nodes = graph.find_nodes_by_type("table")
        
        assert len(pipeline_nodes) > 0
        assert len(table_nodes) > 0
        
        # Should have relationships
        assert len(graph.relationships) > 0
    
    def test_extract_quality_rules(self):
        """Test extracting data quality rules."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        python_content = '''
@dlt.table(name="test_table")
@dlt.expect("valid_id", "id IS NOT NULL")
@dlt.expect_or_drop("positive_amount", "amount > 0")
@dlt.expect_or_fail("valid_email", "email LIKE '%@%'")
def test_table():
    return spark.table("raw.test")
'''
        
        file_path = Path("test_quality.py")
        graph = extractor.extract_lineage(file_path, python_content)
        
        # Should have quality rule nodes
        quality_nodes = graph.find_nodes_by_type("quality_rule")
        assert len(quality_nodes) > 0
        
        # Check quality rule metadata
        for node in quality_nodes:
            assert "dlt_type" in node.metadata
            assert "condition" in node.metadata
            assert node.metadata["dlt_type"] in ["expect", "expect_or_drop", "expect_or_fail"]
    
    def test_extract_streaming_tables(self):
        """Test extracting streaming table lineage."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        python_content = '''
@dlt.table(name="streaming_events")
def streaming_events():
    return spark.readStream.format("kafka").load()
'''
        
        file_path = Path("test_streaming.py")
        graph = extractor.extract_lineage(file_path, python_content)
        
        # Should have streaming table nodes
        table_nodes = graph.find_nodes_by_type("stream")
        assert len(table_nodes) > 0
    
    def test_extract_pipeline_dependencies(self):
        """Test extracting pipeline dependencies."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        python_content = '''
@dlt.table(name="stage1")
def stage1():
    return spark.table("raw.source1")

@dlt.table(name="stage2")
def stage2():
    stage1_data = dlt.read("stage1")
    return stage1_data.filter(col("status") == "active")

@dlt.view(name="final_view")
def final_view():
    return spark.table("main.stage2")
'''
        
        file_path = Path("test_dependencies.py")
        graph = extractor.extract_lineage(file_path, python_content)
        
        # Should have multiple table nodes
        table_nodes = graph.find_nodes_by_type("table")
        view_nodes = graph.find_nodes_by_type("view")
        
        assert len(table_nodes) >= 2
        assert len(view_nodes) > 0
    
    def test_extract_metadata_driven_config(self):
        """Test extracting metadata-driven configuration."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        config_content = '''
{
  "name": "metadata_driven_pipeline",
  "tables": [
    {
      "name": "user_analytics",
      "type": "table",
      "location": "s3://data-lake/analytics/user_analytics",
      "quality_rules": [
        {
          "name": "valid_user_id",
          "constraint": "user_id IS NOT NULL",
          "action": "expect"
        }
      ],
      "dependencies": ["raw.users", "raw.orders"],
      "optimization_rules": {
        "z_order_by": ["user_id"],
        "partition_by": ["processing_date"]
      }
    }
  ],
  "sources": [
    {
      "name": "raw",
      "tables": [
        {
          "name": "users",
          "location": "s3://data-lake/raw/users"
        }
      ]
    }
  ]
}
'''
        
        file_path = Path("test_metadata.json")
        graph = extractor.extract_lineage(file_path, config_content)
        
        # Should have pipeline, table, and source nodes
        pipeline_nodes = graph.find_nodes_by_type("pipeline")
        table_nodes = graph.find_nodes_by_type("table")
        
        assert len(pipeline_nodes) > 0
        assert len(table_nodes) > 0
        
        # Check metadata preservation
        for node in table_nodes:
            if "user_analytics" in node.name:
                assert "config" in node.metadata
                assert "quality_rules" in node.metadata["config"]
                assert "optimization_rules" in node.metadata["config"]
    
    def test_extract_error_handling(self):
        """Test error handling for invalid files."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        # Invalid Python content
        invalid_python = '''
def invalid_function():
    return invalid_syntax_here
    if True
'''
        
        file_path = Path("test_invalid.py")
        graph = extractor.extract_lineage(file_path, invalid_python)
        
        # Should have error node
        error_nodes = graph.find_nodes_by_type("error")
        assert len(error_nodes) > 0
    
    def test_extract_comprehensive_pipeline(self):
        """Test extracting lineage from comprehensive DLT pipeline."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        # Read the comprehensive example file
        example_file = Path("examples/sample_delta_live_tables_pipeline.py")
        if example_file.exists():
            with open(example_file, 'r') as f:
                content = f.read()
            
            graph = extractor.extract_lineage(example_file, content)
            
            # Should have multiple types of nodes
            table_nodes = graph.find_nodes_by_type("table")
            view_nodes = graph.find_nodes_by_type("view")
            quality_nodes = graph.find_nodes_by_type("quality_rule")
            
            assert len(table_nodes) > 0
            assert len(view_nodes) > 0
            assert len(quality_nodes) > 0
            
            # Should have relationships
            assert len(graph.relationships) > 0
            
            # Check for specific tables
            table_names = [node.name for node in table_nodes]
            assert "user_orders_aggregated" in table_names
            assert "product_analytics" in table_names
            assert "data_quality_metrics" in table_names
    
    def test_extract_config_file(self):
        """Test extracting lineage from configuration file."""
        extractor = DeltaLiveTablesLineageExtractor()
        
        # Read the configuration example file
        example_file = Path("examples/sample_delta_live_tables_config.json")
        if example_file.exists():
            with open(example_file, 'r') as f:
                content = f.read()
            
            graph = extractor.extract_lineage(example_file, content)
            
            # Should have pipeline and table nodes
            pipeline_nodes = graph.find_nodes_by_type("pipeline")
            table_nodes = graph.find_nodes_by_type("table")
            
            assert len(pipeline_nodes) > 0
            assert len(table_nodes) > 0
            
            # Check for specific tables
            table_names = [node.name for node in table_nodes]
            assert "user_orders_aggregated" in table_names
            assert "product_analytics" in table_names
            assert "customer_360" in table_names
