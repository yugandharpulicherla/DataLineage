"""
Repository manager for handling local and remote repositories.
"""

import os
import tempfile
from typing import List, Dict, Any, Optional, Union
from pathlib import Path
import logging

from .local_repo import LocalRepository
from .remote_repo import RemoteRepository


class RepositoryManager:
    """Manages access to both local and remote repositories."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the repository manager.
        
        Args:
            config: Configuration dictionary
        """
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)
        self.temp_dir = None
        
        # Initialize repository handlers
        self.local_repo = LocalRepository(config)
        self.remote_repo = RemoteRepository(config)
    
    def get_files(self, 
                  source: Union[str, Path], 
                  file_types: Optional[List[str]] = None,
                  recursive: bool = True) -> List[Path]:
        """
        Get files from a repository (local or remote).
        
        Args:
            source: Path to local directory or URL to remote repository
            file_types: List of file extensions to include (e.g., ['.sql', '.py'])
            recursive: Whether to search recursively
            
        Returns:
            List of file paths
        """
        source_str = str(source)
        
        # Determine if source is local or remote
        if self._is_remote_source(source_str):
            return self._get_remote_files(source_str, file_types, recursive)
        else:
            return self._get_local_files(source_str, file_types, recursive)
    
    def _is_remote_source(self, source: str) -> bool:
        """Check if source is a remote repository URL."""
        remote_indicators = ['http://', 'https://', 'git@', 'ssh://']
        return any(source.startswith(indicator) for indicator in remote_indicators)
    
    def _get_local_files(self, 
                        source: str, 
                        file_types: Optional[List[str]] = None,
                        recursive: bool = True) -> List[Path]:
        """Get files from local directory."""
        try:
            return self.local_repo.get_files(source, file_types, recursive)
        except Exception as e:
            self.logger.error(f"Error accessing local repository {source}: {str(e)}")
            return []
    
    def _get_remote_files(self, 
                         source: str, 
                         file_types: Optional[List[str]] = None,
                         recursive: bool = True) -> List[Path]:
        """Get files from remote repository."""
        try:
            # Clone repository to temporary directory
            temp_path = self.remote_repo.clone_repository(source)
            if not temp_path:
                return []
            
            # Get files from cloned repository
            files = self.local_repo.get_files(temp_path, file_types, recursive)
            
            # Store temp directory for cleanup
            self.temp_dir = temp_path
            
            return files
            
        except Exception as e:
            self.logger.error(f"Error accessing remote repository {source}: {str(e)}")
            return []
    
    def get_repository_info(self, source: Union[str, Path]) -> Dict[str, Any]:
        """
        Get information about a repository.
        
        Args:
            source: Path to local directory or URL to remote repository
            
        Returns:
            Dictionary with repository information
        """
        source_str = str(source)
        
        if self._is_remote_source(source_str):
            return self.remote_repo.get_repository_info(source_str)
        else:
            return self.local_repo.get_repository_info(source_str)
    
    def cleanup(self) -> None:
        """Clean up temporary files and directories."""
        if self.temp_dir and os.path.exists(self.temp_dir):
            try:
                import shutil
                shutil.rmtree(self.temp_dir)
                self.logger.info(f"Cleaned up temporary directory: {self.temp_dir}")
            except Exception as e:
                self.logger.warning(f"Error cleaning up temporary directory: {str(e)}")
            finally:
                self.temp_dir = None
    
    def __enter__(self):
        """Context manager entry."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit with cleanup."""
        self.cleanup()
    
    def __del__(self):
        """Destructor with cleanup."""
        self.cleanup()
