"""
MinIO client for saving reports
"""
from minio import Minio
from minio.error import S3Error
import logging
from typing import Optional
from io import BytesIO
from .config import Config

logger = logging.getLogger(__name__)


class MinIOClient:
    """Client for interacting with MinIO"""
    
    def __init__(self):
        """Initialize MinIO client"""
        self.client = None
        self.available = False
        try:
            self.client = Minio(
                Config.MINIO_ENDPOINT,
                access_key=Config.MINIO_ACCESS_KEY,
                secret_key=Config.MINIO_SECRET_KEY,
                secure=Config.MINIO_SECURE
            )
            self._ensure_bucket_exists()
            self.available = True
            logger.info("MinIO client initialized successfully")
        except Exception as e:
            logger.warning(f"MinIO not available: {e}. Reports will be saved to local output directory only.")
            self.available = False
    
    def _ensure_bucket_exists(self):
        """Ensure the bucket exists, create if not"""
        try:
            if not self.client.bucket_exists(Config.MINIO_BUCKET):
                self.client.make_bucket(Config.MINIO_BUCKET)
                logger.info(f"Created bucket: {Config.MINIO_BUCKET}")
        except S3Error as e:
            logger.error(f"Error ensuring bucket exists: {e}")
            raise
    
    def save_dataframe_as_csv(
        self,
        df,
        object_name: str,
        spark_session
    ):
        """
        Save Spark DataFrame as CSV to MinIO
        
        Args:
            df: Spark DataFrame
            object_name: Object name in MinIO (e.g., 'reports/daily_revenue.csv')
            spark_session: SparkSession instance
        """
        if not self.available:
            logger.warning("MinIO not available, skipping MinIO upload")
            return
        
        try:
            # Convert DataFrame to CSV string
            pandas_df = df.toPandas()
            csv_buffer = BytesIO()
            pandas_df.to_csv(csv_buffer, index=False, encoding='utf-8')
            csv_buffer.seek(0)
            
            # Upload to MinIO
            full_object_name = f"{Config.OUTPUT_BASE_PATH}/{object_name}"
            self.client.put_object(
                Config.MINIO_BUCKET,
                full_object_name,
                csv_buffer,
                length=csv_buffer.getbuffer().nbytes,
                content_type='text/csv'
            )
            
            logger.info(f"Successfully saved {full_object_name} to MinIO")
            
        except Exception as e:
            logger.error(f"Error saving DataFrame to MinIO: {e}")
            raise
    
    def save_csv_string(
        self,
        csv_content: str,
        object_name: str
    ):
        """
        Save CSV string directly to MinIO
        
        Args:
            csv_content: CSV content as string
            object_name: Object name in MinIO
        """
        try:
            csv_bytes = csv_content.encode('utf-8')
            csv_buffer = BytesIO(csv_bytes)
            
            full_object_name = f"{Config.OUTPUT_BASE_PATH}/{object_name}"
            self.client.put_object(
                Config.MINIO_BUCKET,
                full_object_name,
                csv_buffer,
                length=len(csv_bytes),
                content_type='text/csv'
            )
            
            logger.info(f"Successfully saved {full_object_name} to MinIO")
            
        except Exception as e:
            logger.error(f"Error saving CSV to MinIO: {e}")
            raise
