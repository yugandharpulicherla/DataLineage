"""
Lineage graph data structures for representing data lineage relationships.
"""

from typing import Dict, List, Optional, Set, Any
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import uuid


@dataclass
class LineageNode:
    """Represents a node in the lineage graph (table, column, or transformation)."""
    
    id: str
    name: str
    type: str  # 'table', 'column', 'transformation', 'source', 'sink'
    schema: Optional[str] = None
    database: Optional[str] = None
    file_path: Optional[str] = None
    line_number: Optional[int] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    def __post_init__(self):
        if not self.id:
            self.id = str(uuid.uuid4())
    
    def get_full_name(self) -> str:
        """Get the fully qualified name of the node."""
        parts = []
        if self.database:
            parts.append(self.database)
        if self.schema:
            parts.append(self.schema)
        parts.append(self.name)
        return ".".join(parts)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert node to dictionary for JSON serialization."""
        return {
            "id": self.id,
            "name": self.name,
            "type": self.type,
            "schema": self.schema,
            "database": self.database,
            "file_path": self.file_path,
            "line_number": self.line_number,
            "full_name": self.get_full_name(),
            "metadata": self.metadata
        }


@dataclass
class LineageRelationship:
    """Represents a relationship between two nodes in the lineage graph."""
    
    id: str
    source_id: str
    target_id: str
    relationship_type: str  # 'transformation', 'dependency', 'derivation'
    transformation_type: Optional[str] = None  # 'join', 'filter', 'aggregate', etc.
    column_mappings: List[Dict[str, str]] = field(default_factory=list)
    conditions: List[str] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    def __post_init__(self):
        if not self.id:
            self.id = str(uuid.uuid4())
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert relationship to dictionary for JSON serialization."""
        return {
            "id": self.id,
            "source_id": self.source_id,
            "target_id": self.target_id,
            "relationship_type": self.relationship_type,
            "transformation_type": self.transformation_type,
            "column_mappings": self.column_mappings,
            "conditions": self.conditions,
            "metadata": self.metadata
        }


class LineageGraph:
    """Represents the complete data lineage graph."""
    
    def __init__(self):
        self.nodes: Dict[str, LineageNode] = {}
        self.relationships: Dict[str, LineageRelationship] = {}
        self.metadata: Dict[str, Any] = {
            "created_at": datetime.now(timezone.utc).isoformat(),
            "version": "1.0.0"
        }
    
    def add_node(self, node: LineageNode) -> None:
        """Add a node to the graph."""
        self.nodes[node.id] = node
    
    def add_relationship(self, relationship: LineageRelationship) -> None:
        """Add a relationship to the graph."""
        # Validate that both source and target nodes exist
        if relationship.source_id not in self.nodes:
            raise ValueError(f"Source node {relationship.source_id} not found")
        if relationship.target_id not in self.nodes:
            raise ValueError(f"Target node {relationship.target_id} not found")
        
        self.relationships[relationship.id] = relationship
    
    def get_node(self, node_id: str) -> Optional[LineageNode]:
        """Get a node by ID."""
        return self.nodes.get(node_id)
    
    def get_relationship(self, relationship_id: str) -> Optional[LineageRelationship]:
        """Get a relationship by ID."""
        return self.relationships.get(relationship_id)
    
    def find_nodes_by_name(self, name: str) -> List[LineageNode]:
        """Find nodes by name (case-insensitive)."""
        return [node for node in self.nodes.values() 
                if node.name.lower() == name.lower()]
    
    def find_nodes_by_type(self, node_type: str) -> List[LineageNode]:
        """Find nodes by type."""
        return [node for node in self.nodes.values() 
                if node.type == node_type]
    
    def get_predecessors(self, node_id: str) -> List[LineageNode]:
        """Get all predecessor nodes (sources) for a given node."""
        predecessor_ids = {
            rel.source_id for rel in self.relationships.values() 
            if rel.target_id == node_id
        }
        return [self.nodes[node_id] for node_id in predecessor_ids 
                if node_id in self.nodes]
    
    def get_successors(self, node_id: str) -> List[LineageNode]:
        """Get all successor nodes (targets) for a given node."""
        successor_ids = {
            rel.target_id for rel in self.relationships.values() 
            if rel.source_id == node_id
        }
        return [self.nodes[node_id] for node_id in successor_ids 
                if node_id in self.nodes]
    
    def get_lineage_path(self, source_id: str, target_id: str) -> List[LineageNode]:
        """Get the lineage path between two nodes using BFS."""
        if source_id not in self.nodes or target_id not in self.nodes:
            return []
        
        if source_id == target_id:
            return [self.nodes[source_id]]
        
        # BFS to find shortest path
        queue = [(source_id, [source_id])]
        visited = {source_id}
        
        while queue:
            current_id, path = queue.pop(0)
            
            for rel in self.relationships.values():
                if rel.source_id == current_id and rel.target_id not in visited:
                    new_path = path + [rel.target_id]
                    if rel.target_id == target_id:
                        return [self.nodes[node_id] for node_id in new_path]
                    
                    visited.add(rel.target_id)
                    queue.append((rel.target_id, new_path))
        
        return []
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert the entire graph to a dictionary for JSON serialization."""
        return {
            "metadata": self.metadata,
            "nodes": [node.to_dict() for node in self.nodes.values()],
            "relationships": [rel.to_dict() for rel in self.relationships.values()],
            "statistics": {
                "total_nodes": len(self.nodes),
                "total_relationships": len(self.relationships),
                "node_types": {
                    node_type: len(self.find_nodes_by_type(node_type))
                    for node_type in set(node.type for node in self.nodes.values())
                }
            }
        }
    
    def to_json(self, indent: int = 2) -> str:
        """Convert the graph to JSON string."""
        return json.dumps(self.to_dict(), indent=indent, default=str)
    
    def save_to_file(self, file_path: str, indent: int = 2) -> None:
        """Save the graph to a JSON file."""
        with open(file_path, 'w', encoding='utf-8') as f:
            f.write(self.to_json(indent=indent))
    
    def merge(self, other: 'LineageGraph') -> None:
        """Merge another lineage graph into this one."""
        # Add nodes from other graph
        for node in other.nodes.values():
            if node.id not in self.nodes:
                self.add_node(node)
        
        # Add relationships from other graph
        for rel in other.relationships.values():
            if rel.id not in self.relationships:
                self.add_relationship(rel)
        
        # Merge metadata
        self.metadata.update(other.metadata)
    
    def validate(self) -> List[str]:
        """Validate the graph and return any issues found."""
        issues = []
        
        # Check for orphaned relationships
        for rel in self.relationships.values():
            if rel.source_id not in self.nodes:
                issues.append(f"Relationship {rel.id} references non-existent source node {rel.source_id}")
            if rel.target_id not in self.nodes:
                issues.append(f"Relationship {rel.id} references non-existent target node {rel.target_id}")
        
        # Check for duplicate node IDs
        node_ids = [node.id for node in self.nodes.values()]
        if len(node_ids) != len(set(node_ids)):
            issues.append("Duplicate node IDs found")
        
        # Check for duplicate relationship IDs
        rel_ids = [rel.id for rel in self.relationships.values()]
        if len(rel_ids) != len(set(rel_ids)):
            issues.append("Duplicate relationship IDs found")
        
        return issues
