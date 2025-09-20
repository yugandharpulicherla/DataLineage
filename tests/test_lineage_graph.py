"""
Tests for the lineage graph data structure.
"""

import pytest
from data_lineage_extractor.core.lineage_graph import LineageGraph, LineageNode, LineageRelationship


class TestLineageNode:
    """Test cases for LineageNode."""
    
    def test_create_node(self):
        """Test creating a node."""
        node = LineageNode(
            id="test_node",
            name="test_table",
            type="table",
            schema="public",
            database="test_db"
        )
        
        assert node.id == "test_node"
        assert node.name == "test_table"
        assert node.type == "table"
        assert node.schema == "public"
        assert node.database == "test_db"
    
    def test_get_full_name(self):
        """Test getting fully qualified name."""
        node = LineageNode(
            id="test_node",
            name="test_table",
            type="table",
            schema="public",
            database="test_db"
        )
        
        assert node.get_full_name() == "test_db.public.test_table"
    
    def test_to_dict(self):
        """Test converting node to dictionary."""
        node = LineageNode(
            id="test_node",
            name="test_table",
            type="table",
            schema="public",
            database="test_db"
        )
        
        node_dict = node.to_dict()
        
        assert node_dict["id"] == "test_node"
        assert node_dict["name"] == "test_table"
        assert node_dict["type"] == "table"
        assert node_dict["full_name"] == "test_db.public.test_table"


class TestLineageRelationship:
    """Test cases for LineageRelationship."""
    
    def test_create_relationship(self):
        """Test creating a relationship."""
        rel = LineageRelationship(
            id="test_rel",
            source_id="source_node",
            target_id="target_node",
            relationship_type="transformation",
            transformation_type="sql_select"
        )
        
        assert rel.id == "test_rel"
        assert rel.source_id == "source_node"
        assert rel.target_id == "target_node"
        assert rel.relationship_type == "transformation"
        assert rel.transformation_type == "sql_select"
    
    def test_to_dict(self):
        """Test converting relationship to dictionary."""
        rel = LineageRelationship(
            id="test_rel",
            source_id="source_node",
            target_id="target_node",
            relationship_type="transformation",
            transformation_type="sql_select"
        )
        
        rel_dict = rel.to_dict()
        
        assert rel_dict["id"] == "test_rel"
        assert rel_dict["source_id"] == "source_node"
        assert rel_dict["target_id"] == "target_node"
        assert rel_dict["relationship_type"] == "transformation"


class TestLineageGraph:
    """Test cases for LineageGraph."""
    
    def test_create_graph(self):
        """Test creating an empty graph."""
        graph = LineageGraph()
        
        assert len(graph.nodes) == 0
        assert len(graph.relationships) == 0
        assert "created_at" in graph.metadata
    
    def test_add_node(self):
        """Test adding a node to the graph."""
        graph = LineageGraph()
        node = LineageNode(
            id="test_node",
            name="test_table",
            type="table"
        )
        
        graph.add_node(node)
        
        assert len(graph.nodes) == 1
        assert "test_node" in graph.nodes
        assert graph.get_node("test_node") == node
    
    def test_add_relationship(self):
        """Test adding a relationship to the graph."""
        graph = LineageGraph()
        
        # Add nodes first
        source_node = LineageNode(
            id="source_node",
            name="source_table",
            type="table"
        )
        target_node = LineageNode(
            id="target_node",
            name="target_table",
            type="table"
        )
        
        graph.add_node(source_node)
        graph.add_node(target_node)
        
        # Add relationship
        rel = LineageRelationship(
            id="test_rel",
            source_id="source_node",
            target_id="target_node",
            relationship_type="transformation"
        )
        
        graph.add_relationship(rel)
        
        assert len(graph.relationships) == 1
        assert "test_rel" in graph.relationships
        assert graph.get_relationship("test_rel") == rel
    
    def test_add_relationship_missing_nodes(self):
        """Test adding relationship with missing nodes."""
        graph = LineageGraph()
        
        rel = LineageRelationship(
            id="test_rel",
            source_id="missing_source",
            target_id="missing_target",
            relationship_type="transformation"
        )
        
        with pytest.raises(ValueError):
            graph.add_relationship(rel)
    
    def test_find_nodes_by_name(self):
        """Test finding nodes by name."""
        graph = LineageGraph()
        
        node1 = LineageNode(id="node1", name="table1", type="table")
        node2 = LineageNode(id="node2", name="table2", type="table")
        node3 = LineageNode(id="node3", name="table1", type="column")
        
        graph.add_node(node1)
        graph.add_node(node2)
        graph.add_node(node3)
        
        # Find nodes by name (case-insensitive)
        found_nodes = graph.find_nodes_by_name("table1")
        assert len(found_nodes) == 2
        assert node1 in found_nodes
        assert node3 in found_nodes
    
    def test_find_nodes_by_type(self):
        """Test finding nodes by type."""
        graph = LineageGraph()
        
        table_node = LineageNode(id="table1", name="table1", type="table")
        column_node = LineageNode(id="col1", name="col1", type="column")
        
        graph.add_node(table_node)
        graph.add_node(column_node)
        
        table_nodes = graph.find_nodes_by_type("table")
        column_nodes = graph.find_nodes_by_type("column")
        
        assert len(table_nodes) == 1
        assert table_node in table_nodes
        assert len(column_nodes) == 1
        assert column_node in column_nodes
    
    def test_get_predecessors(self):
        """Test getting predecessor nodes."""
        graph = LineageGraph()
        
        # Create nodes
        source = LineageNode(id="source", name="source", type="table")
        intermediate = LineageNode(id="intermediate", name="intermediate", type="table")
        target = LineageNode(id="target", name="target", type="table")
        
        graph.add_node(source)
        graph.add_node(intermediate)
        graph.add_node(target)
        
        # Create relationships
        rel1 = LineageRelationship(
            id="rel1",
            source_id="source",
            target_id="intermediate",
            relationship_type="transformation"
        )
        rel2 = LineageRelationship(
            id="rel2",
            source_id="intermediate",
            target_id="target",
            relationship_type="transformation"
        )
        
        graph.add_relationship(rel1)
        graph.add_relationship(rel2)
        
        # Test predecessors
        target_predecessors = graph.get_predecessors("target")
        assert len(target_predecessors) == 1
        assert intermediate in target_predecessors
        
        intermediate_predecessors = graph.get_predecessors("intermediate")
        assert len(intermediate_predecessors) == 1
        assert source in intermediate_predecessors
    
    def test_get_successors(self):
        """Test getting successor nodes."""
        graph = LineageGraph()
        
        # Create nodes
        source = LineageNode(id="source", name="source", type="table")
        intermediate = LineageNode(id="intermediate", name="intermediate", type="table")
        target = LineageNode(id="target", name="target", type="table")
        
        graph.add_node(source)
        graph.add_node(intermediate)
        graph.add_node(target)
        
        # Create relationships
        rel1 = LineageRelationship(
            id="rel1",
            source_id="source",
            target_id="intermediate",
            relationship_type="transformation"
        )
        rel2 = LineageRelationship(
            id="rel2",
            source_id="intermediate",
            target_id="target",
            relationship_type="transformation"
        )
        
        graph.add_relationship(rel1)
        graph.add_relationship(rel2)
        
        # Test successors
        source_successors = graph.get_successors("source")
        assert len(source_successors) == 1
        assert intermediate in source_successors
        
        intermediate_successors = graph.get_successors("intermediate")
        assert len(intermediate_successors) == 1
        assert target in intermediate_successors
    
    def test_to_dict(self):
        """Test converting graph to dictionary."""
        graph = LineageGraph()
        
        # Add a node
        node = LineageNode(id="test_node", name="test_table", type="table")
        graph.add_node(node)
        
        graph_dict = graph.to_dict()
        
        assert "metadata" in graph_dict
        assert "nodes" in graph_dict
        assert "relationships" in graph_dict
        assert "statistics" in graph_dict
        assert len(graph_dict["nodes"]) == 1
        assert len(graph_dict["relationships"]) == 0
    
    def test_validate(self):
        """Test graph validation."""
        graph = LineageGraph()
        
        # Valid graph
        source = LineageNode(id="source", name="source", type="table")
        target = LineageNode(id="target", name="target", type="table")
        
        graph.add_node(source)
        graph.add_node(target)
        
        rel = LineageRelationship(
            id="rel1",
            source_id="source",
            target_id="target",
            relationship_type="transformation"
        )
        graph.add_relationship(rel)
        
        issues = graph.validate()
        assert len(issues) == 0
        
        # Invalid graph with orphaned relationship
        bad_rel = LineageRelationship(
            id="bad_rel",
            source_id="missing_source",
            target_id="missing_target",
            relationship_type="transformation"
        )
        graph.relationships["bad_rel"] = bad_rel
        
        issues = graph.validate()
        assert len(issues) > 0
        assert any("missing_source" in issue for issue in issues)
