#!/usr/bin/env python3
"""
Multi-Cloud Data Integration - Cloud abstraction layer
"""

import boto3
from azure.storage.blob import BlobServiceClient
from azure.identity import DefaultAzureCredential
from google.cloud import storage as gcs
from google.cloud import bigquery
import pandas as pd
import logging
from typing import Dict, List, Any, Optional, Union
from abc import ABC, abstractmethod
from dataclasses import dataclass
import json
from datetime import datetime
import os

@dataclass
class CloudConfig:
    """Cloud configuration"""
    provider: str
    region: str
    credentials: Dict[str, Any]
    
@dataclass
class DataTransferJob:
    """Data transfer job definition"""
    job_id: str
    source_provider: str
    target_provider: str
    source_path: str
    target_path: str
    status: str
    created_at: datetime
    completed_at: Optional[datetime] = None
    error_message: Optional[str] = None

class CloudStorageInterface(ABC):
    """Abstract interface for cloud storage operations"""
    
    @abstractmethod
    def upload_file(self, local_path: str, remote_path: str) -> bool:
        pass
    
    @abstractmethod
    def download_file(self, remote_path: str, local_path: str) -> bool:
        pass
    
    @abstractmethod
    def list_files(self, prefix: str = "") -> List[str]:
        pass
    
    @abstractmethod
    def delete_file(self, remote_path: str) -> bool:
        pass
    
    @abstractmethod
    def copy_file(self, source_path: str, target_path: str) -> bool:
        pass

class AWSStorageAdapter(CloudStorageInterface):
    """AWS S3 storage adapter"""
    
    def __init__(self, config: CloudConfig):
        self.config = config
        self.s3_client = boto3.client(
            's3',
            region_name=config.region,
            aws_access_key_id=config.credentials.get('access_key_id'),
            aws_secret_access_key=config.credentials.get('secret_access_key')
        )
        self.bucket_name = config.credentials.get('bucket_name')
        self.logger = logging.getLogger(__name__)
    
    def upload_file(self, local_path: str, remote_path: str) -> bool:
        try:
            self.s3_client.upload_file(local_path, self.bucket_name, remote_path)
            self.logger.info(f"Uploaded {local_path} to s3://{self.bucket_name}/{remote_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to upload to S3: {e}")
            return False
    
    def download_file(self, remote_path: str, local_path: str) -> bool:
        try:
            self.s3_client.download_file(self.bucket_name, remote_path, local_path)
            self.logger.info(f"Downloaded s3://{self.bucket_name}/{remote_path} to {local_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to download from S3: {e}")
            return False
    
    def list_files(self, prefix: str = "") -> List[str]:
        try:
            response = self.s3_client.list_objects_v2(
                Bucket=self.bucket_name,
                Prefix=prefix
            )
            return [obj['Key'] for obj in response.get('Contents', [])]
        except Exception as e:
            self.logger.error(f"Failed to list S3 files: {e}")
            return []
    
    def delete_file(self, remote_path: str) -> bool:
        try:
            self.s3_client.delete_object(Bucket=self.bucket_name, Key=remote_path)
            self.logger.info(f"Deleted s3://{self.bucket_name}/{remote_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to delete from S3: {e}")
            return False
    
    def copy_file(self, source_path: str, target_path: str) -> bool:
        try:
            copy_source = {'Bucket': self.bucket_name, 'Key': source_path}
            self.s3_client.copy_object(
                CopySource=copy_source,
                Bucket=self.bucket_name,
                Key=target_path
            )
            self.logger.info(f"Copied {source_path} to {target_path} in S3")
            return True
        except Exception as e:
            self.logger.error(f"Failed to copy in S3: {e}")
            return False

class AzureStorageAdapter(CloudStorageInterface):
    """Azure Blob Storage adapter"""
    
    def __init__(self, config: CloudConfig):
        self.config = config
        account_url = f"https://{config.credentials['account_name']}.blob.core.windows.net"
        
        if 'account_key' in config.credentials:
            self.blob_service = BlobServiceClient(
                account_url=account_url,
                credential=config.credentials['account_key']
            )
        else:
            self.blob_service = BlobServiceClient(
                account_url=account_url,
                credential=DefaultAzureCredential()
            )
        
        self.container_name = config.credentials.get('container_name')
        self.logger = logging.getLogger(__name__)
    
    def upload_file(self, local_path: str, remote_path: str) -> bool:
        try:
            blob_client = self.blob_service.get_blob_client(
                container=self.container_name,
                blob=remote_path
            )
            with open(local_path, 'rb') as data:
                blob_client.upload_blob(data, overwrite=True)
            self.logger.info(f"Uploaded {local_path} to Azure blob {remote_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to upload to Azure: {e}")
            return False
    
    def download_file(self, remote_path: str, local_path: str) -> bool:
        try:
            blob_client = self.blob_service.get_blob_client(
                container=self.container_name,
                blob=remote_path
            )
            with open(local_path, 'wb') as download_file:
                download_file.write(blob_client.download_blob().readall())
            self.logger.info(f"Downloaded Azure blob {remote_path} to {local_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to download from Azure: {e}")
            return False
    
    def list_files(self, prefix: str = "") -> List[str]:
        try:
            container_client = self.blob_service.get_container_client(self.container_name)
            return [blob.name for blob in container_client.list_blobs(name_starts_with=prefix)]
        except Exception as e:
            self.logger.error(f"Failed to list Azure blobs: {e}")
            return []
    
    def delete_file(self, remote_path: str) -> bool:
        try:
            blob_client = self.blob_service.get_blob_client(
                container=self.container_name,
                blob=remote_path
            )
            blob_client.delete_blob()
            self.logger.info(f"Deleted Azure blob {remote_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to delete from Azure: {e}")
            return False
    
    def copy_file(self, source_path: str, target_path: str) -> bool:
        try:
            source_blob = self.blob_service.get_blob_client(
                container=self.container_name,
                blob=source_path
            )
            target_blob = self.blob_service.get_blob_client(
                container=self.container_name,
                blob=target_path
            )
            target_blob.start_copy_from_url(source_blob.url)
            self.logger.info(f"Copied {source_path} to {target_path} in Azure")
            return True
        except Exception as e:
            self.logger.error(f"Failed to copy in Azure: {e}")
            return False

class GCPStorageAdapter(CloudStorageInterface):
    """Google Cloud Storage adapter"""
    
    def __init__(self, config: CloudConfig):
        self.config = config
        os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = config.credentials.get('service_account_path', '')
        self.client = gcs.Client(project=config.credentials.get('project_id'))
        self.bucket_name = config.credentials.get('bucket_name')
        self.bucket = self.client.bucket(self.bucket_name)
        self.logger = logging.getLogger(__name__)
    
    def upload_file(self, local_path: str, remote_path: str) -> bool:
        try:
            blob = self.bucket.blob(remote_path)
            blob.upload_from_filename(local_path)
            self.logger.info(f"Uploaded {local_path} to GCS gs://{self.bucket_name}/{remote_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to upload to GCS: {e}")
            return False
    
    def download_file(self, remote_path: str, local_path: str) -> bool:
        try:
            blob = self.bucket.blob(remote_path)
            blob.download_to_filename(local_path)
            self.logger.info(f"Downloaded gs://{self.bucket_name}/{remote_path} to {local_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to download from GCS: {e}")
            return False
    
    def list_files(self, prefix: str = "") -> List[str]:
        try:
            blobs = self.client.list_blobs(self.bucket_name, prefix=prefix)
            return [blob.name for blob in blobs]
        except Exception as e:
            self.logger.error(f"Failed to list GCS files: {e}")
            return []
    
    def delete_file(self, remote_path: str) -> bool:
        try:
            blob = self.bucket.blob(remote_path)
            blob.delete()
            self.logger.info(f"Deleted gs://{self.bucket_name}/{remote_path}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to delete from GCS: {e}")
            return False
    
    def copy_file(self, source_path: str, target_path: str) -> bool:
        try:
            source_blob = self.bucket.blob(source_path)
            target_blob = self.bucket.blob(target_path)
            target_blob.rewrite(source_blob)
            self.logger.info(f"Copied {source_path} to {target_path} in GCS")
            return True
        except Exception as e:
            self.logger.error(f"Failed to copy in GCS: {e}")
            return False

class MultiCloudDataIntegration:
    """Multi-cloud data integration orchestrator"""
    
    def __init__(self):
        self.providers: Dict[str, CloudStorageInterface] = {}
        self.logger = logging.getLogger(__name__)
        self.transfer_jobs: List[DataTransferJob] = []
    
    def register_provider(self, name: str, config: CloudConfig):
        """Register a cloud provider"""
        if config.provider.lower() == 'aws':
            self.providers[name] = AWSStorageAdapter(config)
        elif config.provider.lower() == 'azure':
            self.providers[name] = AzureStorageAdapter(config)
        elif config.provider.lower() == 'gcp':
            self.providers[name] = GCPStorageAdapter(config)
        else:
            raise ValueError(f"Unsupported provider: {config.provider}")
        
        self.logger.info(f"Registered {config.provider} provider as '{name}'")
    
    def cross_cloud_copy(self, source_provider: str, source_path: str,
                        target_provider: str, target_path: str) -> str:
        """Copy data between different cloud providers"""
        job_id = f"transfer_{int(datetime.now().timestamp())}"
        
        job = DataTransferJob(
            job_id=job_id,
            source_provider=source_provider,
            target_provider=target_provider,
            source_path=source_path,
            target_path=target_path,
            status="STARTED",
            created_at=datetime.now()
        )
        
        self.transfer_jobs.append(job)
        
        try:
            # Download from source to temporary location
            temp_file = f"/tmp/{job_id}_temp_file"
            
            if not self.providers[source_provider].download_file(source_path, temp_file):
                job.status = "FAILED"
                job.error_message = "Failed to download from source"
                job.completed_at = datetime.now()
                return job_id
            
            # Upload to target
            if not self.providers[target_provider].upload_file(temp_file, target_path):
                job.status = "FAILED"
                job.error_message = "Failed to upload to target"
                job.completed_at = datetime.now()
                return job_id
            
            # Clean up temp file
            if os.path.exists(temp_file):
                os.remove(temp_file)
            
            job.status = "COMPLETED"
            job.completed_at = datetime.now()
            
            self.logger.info(f"Successfully transferred {source_path} from {source_provider} "
                           f"to {target_path} in {target_provider}")
            
        except Exception as e:
            job.status = "FAILED"
            job.error_message = str(e)
            job.completed_at = datetime.now()
            self.logger.error(f"Transfer job {job_id} failed: {e}")
        
        return job_id
    
    def sync_directories(self, source_provider: str, source_prefix: str,
                        target_provider: str, target_prefix: str) -> List[str]:
        """Sync entire directories between cloud providers"""
        job_ids = []
        
        # List files in source
        source_files = self.providers[source_provider].list_files(source_prefix)
        
        for source_file in source_files:
            # Calculate target path
            relative_path = source_file[len(source_prefix):].lstrip('/')
            target_file = f"{target_prefix.rstrip('/')}/{relative_path}"
            
            # Start transfer job
            job_id = self.cross_cloud_copy(
                source_provider, source_file,
                target_provider, target_file
            )
            job_ids.append(job_id)
        
        return job_ids
    
    def get_job_status(self, job_id: str) -> Optional[DataTransferJob]:
        """Get status of a transfer job"""
        for job in self.transfer_jobs:
            if job.job_id == job_id:
                return job
        return None
    
    def calculate_costs(self, provider: str, operation: str, data_size_gb: float) -> float:
        """Calculate estimated costs for operations"""
        # Simplified cost calculation (real implementation would use actual pricing APIs)
        cost_matrix = {
            'aws': {
                'storage': 0.023,  # per GB per month
                'transfer_out': 0.09,  # per GB
                'requests': 0.0004  # per 1000 requests
            },
            'azure': {
                'storage': 0.024,
                'transfer_out': 0.087,
                'requests': 0.0004
            },
            'gcp': {
                'storage': 0.020,
                'transfer_out': 0.12,
                'requests': 0.0005
            }
        }
        
        if provider not in cost_matrix:
            return 0.0
        
        if operation == 'storage':
            return cost_matrix[provider]['storage'] * data_size_gb
        elif operation == 'transfer':
            return cost_matrix[provider]['transfer_out'] * data_size_gb
        elif operation == 'requests':
            return cost_matrix[provider]['requests'] * (data_size_gb * 10)  # Estimate requests
        
        return 0.0
    
    def optimize_workload_placement(self, workload_requirements: Dict[str, Any]) -> str:
        """Recommend optimal cloud provider for workload"""
        scores = {}
        
        for provider_name, provider in self.providers.items():
            score = 0
            
            # Cost factor
            storage_cost = self.calculate_costs(
                provider.config.provider.lower(),
                'storage',
                workload_requirements.get('storage_gb', 0)
            )
            transfer_cost = self.calculate_costs(
                provider.config.provider.lower(),
                'transfer',
                workload_requirements.get('transfer_gb', 0)
            )
            
            total_cost = storage_cost + transfer_cost
            score += (1000 - total_cost) / 10  # Lower cost = higher score
            
            # Region preference
            preferred_region = workload_requirements.get('preferred_region', '')
            if preferred_region and preferred_region in provider.config.region:
                score += 50
            
            # Performance requirements
            if workload_requirements.get('high_performance', False):
                performance_scores = {'aws': 90, 'azure': 85, 'gcp': 88}
                score += performance_scores.get(provider.config.provider.lower(), 70)
            
            scores[provider_name] = score
        
        # Return provider with highest score
        return max(scores, key=scores.get) if scores else ""
    
    def create_disaster_recovery_plan(self, primary_provider: str, 
                                    backup_providers: List[str]) -> Dict[str, Any]:
        """Create disaster recovery plan"""
        plan = {
            'primary_provider': primary_provider,
            'backup_providers': backup_providers,
            'replication_schedule': 'daily',
            'recovery_procedures': [],
            'monitoring_checks': []
        }
        
        # Add replication procedures
        for backup_provider in backup_providers:
            plan['recovery_procedures'].append({
                'step': f"Replicate from {primary_provider} to {backup_provider}",
                'command': f"sync_directories('{primary_provider}', 'data/', '{backup_provider}', 'backup/')",
                'frequency': 'daily'
            })
        
        # Add monitoring checks
        plan['monitoring_checks'] = [
            'Verify primary provider availability',
            'Check replication lag',
            'Validate backup data integrity',
            'Test failover procedures'
        ]
        
        return plan

def main():
    """Example usage"""
    logging.basicConfig(level=logging.INFO)
    
    # Initialize multi-cloud integration
    integration = MultiCloudDataIntegration()
    
    # Register cloud providers (example configurations)
    aws_config = CloudConfig(
        provider='aws',
        region='us-east-1',
        credentials={
            'access_key_id': 'your-access-key',
            'secret_access_key': 'your-secret-key',
            'bucket_name': 'your-aws-bucket'
        }
    )
    
    azure_config = CloudConfig(
        provider='azure',
        region='eastus',
        credentials={
            'account_name': 'your-storage-account',
            'account_key': 'your-account-key',
            'container_name': 'your-container'
        }
    )
    
    gcp_config = CloudConfig(
        provider='gcp',
        region='us-central1',
        credentials={
            'project_id': 'your-project-id',
            'service_account_path': '/path/to/service-account.json',
            'bucket_name': 'your-gcp-bucket'
        }
    )
    
    # Register providers
    integration.register_provider('aws-primary', aws_config)
    integration.register_provider('azure-backup', azure_config)
    integration.register_provider('gcp-analytics', gcp_config)
    
    # Example workload optimization
    workload_requirements = {
        'storage_gb': 1000,
        'transfer_gb': 100,
        'preferred_region': 'us-east',
        'high_performance': True
    }
    
    optimal_provider = integration.optimize_workload_placement(workload_requirements)
    print(f"Optimal provider for workload: {optimal_provider}")
    
    # Create disaster recovery plan
    dr_plan = integration.create_disaster_recovery_plan(
        'aws-primary',
        ['azure-backup', 'gcp-analytics']
    )
    
    print("Disaster Recovery Plan:")
    print(json.dumps(dr_plan, indent=2, default=str))

if __name__ == "__main__":
    main()