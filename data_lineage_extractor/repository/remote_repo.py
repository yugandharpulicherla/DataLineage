"""
Remote repository handler for cloning and accessing remote repositories.
"""

import os
import tempfile
import shutil
from typing import List, Dict, Any, Optional
from pathlib import Path
import logging
import re

try:
    import git
    from git import Repo, GitCommandError
except ImportError:
    git = None
    Repo = None
    GitCommandError = Exception

try:
    import requests
except ImportError:
    requests = None


class RemoteRepository:
    """Handles access to remote repositories."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the remote repository handler.
        
        Args:
            config: Configuration dictionary
        """
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)
        self.temp_dir = self.config.get('temp_dir', tempfile.gettempdir())
        self.clone_timeout = self.config.get('clone_timeout', 300)  # 5 minutes
        self.max_repo_size = self.config.get('max_repo_size', 100 * 1024 * 1024)  # 100MB
        
        if not git:
            self.logger.warning("GitPython not available. Remote repository access will be limited.")
    
    def clone_repository(self, url: str, branch: Optional[str] = None) -> Optional[Path]:
        """
        Clone a remote repository to a temporary directory.
        
        Args:
            url: Repository URL
            branch: Specific branch to clone (optional)
            
        Returns:
            Path to cloned repository, or None if error
        """
        if not git or not Repo:
            self.logger.error("GitPython not available for cloning repositories")
            return None
        
        try:
            # Create temporary directory
            temp_path = Path(tempfile.mkdtemp(prefix='data_lineage_', dir=self.temp_dir))
            
            # Clone repository
            clone_kwargs = {
                'url': url,
                'to_path': str(temp_path),
                'timeout': self.clone_timeout
            }
            
            if branch:
                clone_kwargs['branch'] = branch
            
            self.logger.info(f"Cloning repository: {url}")
            repo = Repo.clone_from(**clone_kwargs)
            
            # Check repository size
            repo_size = self._get_repository_size(temp_path)
            if repo_size > self.max_repo_size:
                self.logger.warning(f"Repository size ({repo_size} bytes) exceeds limit ({self.max_repo_size} bytes)")
                shutil.rmtree(temp_path)
                return None
            
            self.logger.info(f"Successfully cloned repository to {temp_path}")
            return temp_path
            
        except GitCommandError as e:
            self.logger.error(f"Git error cloning repository {url}: {str(e)}")
            if temp_path and temp_path.exists():
                shutil.rmtree(temp_path)
            return None
        except Exception as e:
            self.logger.error(f"Error cloning repository {url}: {str(e)}")
            if temp_path and temp_path.exists():
                shutil.rmtree(temp_path)
            return None
    
    def get_repository_info(self, url: str) -> Dict[str, Any]:
        """
        Get information about a remote repository.
        
        Args:
            url: Repository URL
            
        Returns:
            Dictionary with repository information
        """
        info = {
            'type': 'remote',
            'url': url,
            'platform': self._detect_platform(url),
            'owner': self._extract_owner(url),
            'name': self._extract_repo_name(url),
            'cloneable': self._is_cloneable(url)
        }
        
        # Try to get additional information from API
        if info['platform'] in ['github', 'gitlab']:
            api_info = self._get_api_info(url, info['platform'])
            info.update(api_info)
        
        return info
    
    def _detect_platform(self, url: str) -> str:
        """Detect the platform from repository URL."""
        if 'github.com' in url:
            return 'github'
        elif 'gitlab.com' in url or 'gitlab.' in url:
            return 'gitlab'
        elif 'bitbucket.org' in url:
            return 'bitbucket'
        elif 'dev.azure.com' in url or 'visualstudio.com' in url:
            return 'azure_devops'
        else:
            return 'unknown'
    
    def _extract_owner(self, url: str) -> Optional[str]:
        """Extract owner/organization from repository URL."""
        patterns = [
            r'github\.com/([^/]+)/',
            r'gitlab\.com/([^/]+)/',
            r'bitbucket\.org/([^/]+)/',
            r'dev\.azure\.com/([^/]+)/',
            r'visualstudio\.com/([^/]+)/'
        ]
        
        for pattern in patterns:
            match = re.search(pattern, url)
            if match:
                return match.group(1)
        
        return None
    
    def _extract_repo_name(self, url: str) -> Optional[str]:
        """Extract repository name from URL."""
        patterns = [
            r'github\.com/[^/]+/([^/]+?)(?:\.git)?/?$',
            r'gitlab\.com/[^/]+/([^/]+?)(?:\.git)?/?$',
            r'bitbucket\.org/[^/]+/([^/]+?)(?:\.git)?/?$',
            r'dev\.azure\.com/[^/]+/[^/]+/_git/([^/]+?)(?:\.git)?/?$',
            r'visualstudio\.com/[^/]+/_git/([^/]+?)(?:\.git)?/?$'
        ]
        
        for pattern in patterns:
            match = re.search(pattern, url)
            if match:
                return match.group(1)
        
        return None
    
    def _is_cloneable(self, url: str) -> bool:
        """Check if repository is cloneable."""
        if not git or not Repo:
            return False
        
        try:
            # Try to get repository info without cloning
            repo = Repo.init()
            remote = repo.create_remote('origin', url)
            remote.fetch()
            return True
        except Exception:
            return False
    
    def _get_api_info(self, url: str, platform: str) -> Dict[str, Any]:
        """Get additional information from platform API."""
        if not requests:
            return {}
        
        try:
            if platform == 'github':
                return self._get_github_info(url)
            elif platform == 'gitlab':
                return self._get_gitlab_info(url)
        except Exception as e:
            self.logger.debug(f"Error getting API info: {str(e)}")
        
        return {}
    
    def _get_github_info(self, url: str) -> Dict[str, Any]:
        """Get information from GitHub API."""
        owner = self._extract_owner(url)
        repo_name = self._extract_repo_name(url)
        
        if not owner or not repo_name:
            return {}
        
        api_url = f"https://api.github.com/repos/{owner}/{repo_name}"
        
        try:
            response = requests.get(api_url, timeout=10)
            if response.status_code == 200:
                data = response.json()
                return {
                    'description': data.get('description'),
                    'language': data.get('language'),
                    'stars': data.get('stargazers_count'),
                    'forks': data.get('forks_count'),
                    'size': data.get('size'),
                    'default_branch': data.get('default_branch'),
                    'created_at': data.get('created_at'),
                    'updated_at': data.get('updated_at')
                }
        except Exception as e:
            self.logger.debug(f"Error fetching GitHub API info: {str(e)}")
        
        return {}
    
    def _get_gitlab_info(self, url: str) -> Dict[str, Any]:
        """Get information from GitLab API."""
        # GitLab API requires authentication for most endpoints
        # This is a simplified implementation
        return {}
    
    def _get_repository_size(self, repo_path: Path) -> int:
        """Calculate the size of a repository directory."""
        total_size = 0
        try:
            for file_path in repo_path.rglob('*'):
                if file_path.is_file():
                    try:
                        total_size += file_path.stat().st_size
                    except OSError:
                        pass
        except Exception as e:
            self.logger.warning(f"Error calculating repository size: {str(e)}")
        
        return total_size
    
    def cleanup_repository(self, repo_path: Path) -> None:
        """Clean up a cloned repository."""
        try:
            if repo_path.exists():
                shutil.rmtree(repo_path)
                self.logger.debug(f"Cleaned up repository: {repo_path}")
        except Exception as e:
            self.logger.warning(f"Error cleaning up repository {repo_path}: {str(e)}")
    
    def get_available_branches(self, url: str) -> List[str]:
        """Get list of available branches in the repository."""
        if not git or not Repo:
            return []
        
        try:
            # Create a temporary repository to fetch branch information
            temp_path = Path(tempfile.mkdtemp(prefix='data_lineage_branches_', dir=self.temp_dir))
            
            try:
                repo = Repo.clone_from(url, str(temp_path), bare=True)
                branches = [ref.name.split('/')[-1] for ref in repo.refs if not ref.name.startswith('refs/tags/')]
                return branches
            finally:
                if temp_path.exists():
                    shutil.rmtree(temp_path)
                    
        except Exception as e:
            self.logger.error(f"Error getting branches for {url}: {str(e)}")
            return []
    
    def get_commit_info(self, url: str, commit_hash: str) -> Optional[Dict[str, Any]]:
        """Get information about a specific commit."""
        if not git or not Repo:
            return None
        
        try:
            # Clone repository to get commit info
            temp_path = self.clone_repository(url)
            if not temp_path:
                return None
            
            try:
                repo = Repo(temp_path)
                commit = repo.commit(commit_hash)
                
                return {
                    'hash': commit.hexsha,
                    'message': commit.message.strip(),
                    'author': str(commit.author),
                    'date': commit.committed_datetime.isoformat(),
                    'files_changed': len(commit.stats.files),
                    'insertions': commit.stats.total['insertions'],
                    'deletions': commit.stats.total['deletions']
                }
            finally:
                self.cleanup_repository(temp_path)
                
        except Exception as e:
            self.logger.error(f"Error getting commit info for {url}#{commit_hash}: {str(e)}")
            return None
