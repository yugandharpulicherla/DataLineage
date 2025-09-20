"""
Local repository handler for accessing files from local directories.
"""

import os
import stat
from typing import List, Dict, Any, Optional
from pathlib import Path
import logging

try:
    import git
    from git import Repo
except ImportError:
    git = None
    Repo = None


class LocalRepository:
    """Handles access to local repositories and directories."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the local repository handler.
        
        Args:
            config: Configuration dictionary
        """
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)
        self.ignored_patterns = self.config.get('ignored_patterns', [
            '__pycache__', '.git', '.svn', '.hg', '.bzr',
            'node_modules', '.venv', 'venv', '.env',
            '*.pyc', '*.pyo', '*.pyd', '*.so', '*.dll',
            '*.log', '*.tmp', '*.temp', '.DS_Store',
            'Thumbs.db', '*.swp', '*.swo', '*~'
        ])
        self.max_file_size = self.config.get('max_file_size', 10 * 1024 * 1024)  # 10MB
    
    def get_files(self, 
                  source: str, 
                  file_types: Optional[List[str]] = None,
                  recursive: bool = True) -> List[Path]:
        """
        Get files from local directory.
        
        Args:
            source: Path to local directory
            file_types: List of file extensions to include
            recursive: Whether to search recursively
            
        Returns:
            List of file paths
        """
        source_path = Path(source)
        
        if not source_path.exists():
            self.logger.error(f"Source path does not exist: {source}")
            return []
        
        if not source_path.is_dir():
            self.logger.error(f"Source path is not a directory: {source}")
            return []
        
        try:
            files = []
            
            if recursive:
                # Recursive search
                for file_path in source_path.rglob('*'):
                    if self._should_include_file(file_path, file_types):
                        files.append(file_path)
            else:
                # Non-recursive search
                for file_path in source_path.iterdir():
                    if file_path.is_file() and self._should_include_file(file_path, file_types):
                        files.append(file_path)
            
            self.logger.info(f"Found {len(files)} files in {source}")
            return files
            
        except PermissionError as e:
            self.logger.error(f"Permission denied accessing {source}: {str(e)}")
            return []
        except Exception as e:
            self.logger.error(f"Error accessing {source}: {str(e)}")
            return []
    
    def _should_include_file(self, file_path: Path, file_types: Optional[List[str]] = None) -> bool:
        """
        Check if a file should be included in the results.
        
        Args:
            file_path: Path to the file
            file_types: List of file extensions to include
            
        Returns:
            True if file should be included
        """
        # Check if file exists and is readable
        if not file_path.exists() or not file_path.is_file():
            return False
        
        # Check file size
        try:
            file_size = file_path.stat().st_size
            if file_size > self.max_file_size:
                self.logger.debug(f"Skipping large file: {file_path} ({file_size} bytes)")
                return False
        except OSError:
            return False
        
        # Check if file is ignored
        if self._is_ignored(file_path):
            return False
        
        # Check file type
        if file_types:
            return file_path.suffix.lower() in [ft.lower() for ft in file_types]
        
        return True
    
    def _is_ignored(self, file_path: Path) -> bool:
        """
        Check if a file should be ignored based on patterns.
        
        Args:
            file_path: Path to the file
            
        Returns:
            True if file should be ignored
        """
        file_str = str(file_path)
        
        for pattern in self.ignored_patterns:
            if self._matches_pattern(file_str, pattern):
                return True
        
        return False
    
    def _matches_pattern(self, file_path: str, pattern: str) -> bool:
        """
        Check if file path matches a pattern.
        
        Args:
            file_path: File path to check
            pattern: Pattern to match against
            
        Returns:
            True if pattern matches
        """
        import fnmatch
        
        # Convert pattern to lowercase for case-insensitive matching
        file_path_lower = file_path.lower()
        pattern_lower = pattern.lower()
        
        # Check if any part of the path matches the pattern
        path_parts = file_path_lower.split(os.sep)
        for part in path_parts:
            if fnmatch.fnmatch(part, pattern_lower):
                return True
        
        # Check if the full path matches
        if fnmatch.fnmatch(file_path_lower, pattern_lower):
            return True
        
        return False
    
    def get_repository_info(self, source: str) -> Dict[str, Any]:
        """
        Get information about a local repository.
        
        Args:
            source: Path to local directory
            
        Returns:
            Dictionary with repository information
        """
        source_path = Path(source)
        
        info = {
            'type': 'local',
            'path': str(source_path.absolute()),
            'exists': source_path.exists(),
            'is_directory': source_path.is_dir(),
            'is_git_repo': False,
            'git_info': None,
            'file_count': 0,
            'total_size': 0
        }
        
        if not source_path.exists():
            return info
        
        # Check if it's a git repository
        git_path = source_path / '.git'
        if git_path.exists() and git and Repo:
            try:
                repo = Repo(source_path)
                info['is_git_repo'] = True
                info['git_info'] = {
                    'branch': repo.active_branch.name if not repo.head.is_detached else 'detached',
                    'commit': repo.head.commit.hexsha[:8],
                    'remote_urls': [remote.url for remote in repo.remotes],
                    'is_dirty': repo.is_dirty(),
                    'untracked_files': repo.untracked_files
                }
            except Exception as e:
                self.logger.warning(f"Error reading git info: {str(e)}")
        
        # Calculate file statistics
        try:
            file_count = 0
            total_size = 0
            
            for file_path in source_path.rglob('*'):
                if file_path.is_file() and not self._is_ignored(file_path):
                    file_count += 1
                    try:
                        total_size += file_path.stat().st_size
                    except OSError:
                        pass
            
            info['file_count'] = file_count
            info['total_size'] = total_size
            
        except Exception as e:
            self.logger.warning(f"Error calculating file statistics: {str(e)}")
        
        return info
    
    def read_file(self, file_path: Path) -> Optional[str]:
        """
        Read file content with proper encoding handling.
        
        Args:
            file_path: Path to the file
            
        Returns:
            File content as string, or None if error
        """
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                return f.read()
        except UnicodeDecodeError:
            # Try with different encodings
            for encoding in ['latin-1', 'cp1252', 'iso-8859-1']:
                try:
                    with open(file_path, 'r', encoding=encoding) as f:
                        return f.read()
                except UnicodeDecodeError:
                    continue
            
            # If all encodings fail, read as binary and decode with errors='replace'
            try:
                with open(file_path, 'rb') as f:
                    return f.read().decode('utf-8', errors='replace')
            except Exception as e:
                self.logger.error(f"Error reading file {file_path}: {str(e)}")
                return None
        except Exception as e:
            self.logger.error(f"Error reading file {file_path}: {str(e)}")
            return None
    
    def get_file_info(self, file_path: Path) -> Dict[str, Any]:
        """
        Get information about a file.
        
        Args:
            file_path: Path to the file
            
        Returns:
            Dictionary with file information
        """
        try:
            stat_info = file_path.stat()
            return {
                'path': str(file_path),
                'name': file_path.name,
                'suffix': file_path.suffix,
                'size': stat_info.st_size,
                'modified': stat_info.st_mtime,
                'created': stat_info.st_ctime,
                'is_readable': os.access(file_path, os.R_OK),
                'is_writable': os.access(file_path, os.W_OK),
                'is_executable': os.access(file_path, os.X_OK)
            }
        except Exception as e:
            self.logger.error(f"Error getting file info for {file_path}: {str(e)}")
            return {
                'path': str(file_path),
                'name': file_path.name,
                'suffix': file_path.suffix,
                'error': str(e)
            }
