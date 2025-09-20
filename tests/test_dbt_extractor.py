"""
Test cases for DBTLineageExtractor.
"""

import pytest
from pathlib import Path
from data_lineage_extractor.parsers.dbt_extractor import DBTLineageExtractor


class TestDBTLineageExtractor:
    """Test cases for DBTLineageExtractor."""
    
    def test_init(self):
        """Test extractor initialization."""
        extractor = DBTLineageExtractor()
        assert extractor.project_dir == '.'
        assert extractor.target_schema == 'dbt'
        assert extractor.include_tests == True
        assert extractor.include_macros == True
        assert '.sql' in extractor.supported_extensions
        assert '.yml' in extractor.supported_extensions
        assert '.yaml' in extractor.supported_extensions
        assert '.py' in extractor.supported_extensions
    
    def test_can_parse(self):
        """Test file parsing capability detection."""
        extractor = DBTLineageExtractor()
        
        # Should parse supported files
        assert extractor.can_parse(Path("model.sql"))
        assert extractor.can_parse(Path("schema.yml"))
        assert extractor.can_parse(Path("schema.yaml"))
        assert extractor.can_parse(Path("macros.py"))
        
        # Should not parse non-supported files
        assert not extractor.can_parse(Path("test.txt"))
        assert not extractor.can_parse(Path("data.csv"))
    
    def test_extract_model_lineage(self):
        """Test extracting lineage from dbt model files."""
        extractor = DBTLineageExtractor()
        
        model_content = '''
{{ config(materialized='table') }}

with user_orders as (
    select
        user_id,
        count(*) as total_orders,
        sum(order_amount) as total_amount
    from {{ ref('raw_orders') }}
    group by user_id
),

user_details as (
    select
        user_id,
        first_name,
        last_name,
        email
    from {{ source('raw', 'users') }}
),

final as (
    select
        uo.user_id,
        ud.first_name,
        ud.last_name,
        ud.email,
        uo.total_orders,
        uo.total_amount
    from user_orders uo
    left join user_details ud on uo.user_id = ud.user_id
)

select * from final
'''
        
        file_path = Path("test_model.sql")
        graph = extractor.extract_lineage(file_path, model_content)
        
        # Should have model and source nodes
        model_nodes = graph.find_nodes_by_type("model")
        table_nodes = graph.find_nodes_by_type("table")
        
        assert len(model_nodes) > 0
        assert len(table_nodes) > 0
        
        # Should have relationships
        assert len(graph.relationships) > 0
    
    def test_extract_schema_lineage(self):
        """Test extracting lineage from dbt schema files."""
        extractor = DBTLineageExtractor()
        
        schema_content = '''
version: 2

sources:
  - name: raw
    description: "Raw data from our data warehouse"
    tables:
      - name: users
        description: "User information table"
        columns:
          - name: user_id
            description: "Unique user identifier"
            tests:
              - unique
              - not_null
          - name: email
            description: "User's email address"
            tests:
              - unique
              - not_null

models:
  - name: user_orders_aggregated
    description: "Aggregated user order data"
    columns:
      - name: user_id
        description: "Unique user identifier"
        tests:
          - unique
          - not_null
      - name: total_orders
        description: "Total number of orders"
        tests:
          - not_null
'''
        
        file_path = Path("test_schema.yml")
        graph = extractor.extract_lineage(file_path, schema_content)
        
        # Should have source and model nodes
        source_nodes = [node for node in graph.nodes.values() if node.metadata.get("dbt_type") == "source"]
        model_nodes = [node for node in graph.nodes.values() if node.metadata.get("dbt_type") == "model"]
        
        assert len(source_nodes) > 0
        assert len(model_nodes) > 0
        
        # Should have test nodes if enabled
        if extractor.include_tests:
            test_nodes = [node for node in graph.nodes.values() if node.metadata.get("dbt_type") == "test"]
            assert len(test_nodes) > 0
    
    def test_extract_macro_lineage(self):
        """Test extracting lineage from dbt macro files."""
        extractor = DBTLineageExtractor()
        
        macro_content = '''
{% macro generate_schema_name(custom_schema_name, node) %}
    {%- if custom_schema_name -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.schema }}
    {%- endif -%}
{% endmacro %}

{% macro cents_to_dollars(column_name, precision=2) %}
    round({{ column_name }} / 100.0, {{ precision }})
{% endmacro %}

{% macro get_user_columns() %}
    user_id,
    first_name,
    last_name,
    email
{% endmacro %}
'''
        
        file_path = Path("test_macros.py")
        graph = extractor.extract_lineage(file_path, macro_content)
        
        # Should have macro nodes if enabled
        if extractor.include_macros:
            macro_nodes = [node for node in graph.nodes.values() if node.metadata.get("dbt_type") == "macro"]
            assert len(macro_nodes) > 0
    
    def test_extract_table_references(self):
        """Test extracting table references from SQL content."""
        extractor = DBTLineageExtractor()
        
        sql_content = '''
select * from {{ ref('table1') }}
join {{ source('schema', 'table2') }} on table1.id = table2.id
where table1.status = 'active'
'''
        
        tables = extractor._extract_table_references(sql_content)
        
        # Should extract ref() and source() references
        assert 'table1' in tables
        assert 'schema.table2' in tables
    
    def test_extract_comprehensive_model(self):
        """Test extracting lineage from comprehensive dbt model."""
        extractor = DBTLineageExtractor()
        
        # Read the comprehensive example file
        example_file = Path("examples/sample_dbt_model.sql")
        if example_file.exists():
            with open(example_file, 'r') as f:
                content = f.read()
            
            graph = extractor.extract_lineage(example_file, content)
            
            # Should have model and source nodes
            model_nodes = graph.find_nodes_by_type("model")
            table_nodes = graph.find_nodes_by_type("table")
            
            assert len(model_nodes) > 0
            assert len(table_nodes) > 0
            
            # Should have relationships
            assert len(graph.relationships) > 0
    
    def test_extract_comprehensive_schema(self):
        """Test extracting lineage from comprehensive dbt schema."""
        extractor = DBTLineageExtractor()
        
        # Read the comprehensive example file
        example_file = Path("examples/sample_dbt_schema.yml")
        if example_file.exists():
            with open(example_file, 'r') as f:
                content = f.read()
            
            graph = extractor.extract_lineage(example_file, content)
            
            # Should have source, model, and test nodes
            source_nodes = [node for node in graph.nodes.values() if node.metadata.get("dbt_type") == "source"]
            model_nodes = [node for node in graph.nodes.values() if node.metadata.get("dbt_type") == "model"]
            test_nodes = [node for node in graph.nodes.values() if node.metadata.get("dbt_type") == "test"]
            
            assert len(source_nodes) > 0
            assert len(model_nodes) > 0
            assert len(test_nodes) > 0
    
    def test_extract_error_handling(self):
        """Test error handling for invalid files."""
        extractor = DBTLineageExtractor()
        
        # Invalid YAML content
        invalid_yaml = '''
version: 2
sources:
  - name: raw
    tables:
      - name: users
        columns:
          - name: user_id
            tests:
              - invalid_test: [unclosed list
'''
        
        file_path = Path("test_invalid.yml")
        graph = extractor.extract_lineage(file_path, invalid_yaml)
        
        # Should have error node
        error_nodes = graph.find_nodes_by_type("error")
        assert len(error_nodes) > 0
