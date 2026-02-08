"""
MinIO writer for Structured Streaming outputs
"""
from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery
import logging
from .config import Config
from .minio_client import MinIOClient

logger = logging.getLogger(__name__)


class MinIOStreamingWriter:
    """Write streaming DataFrames to MinIO"""
    
    def __init__(self):
        self.minio_client = MinIOClient()
        self.available = self.minio_client.available
    
    def write_streaming_to_minio(
        self,
        streaming_df: DataFrame,
        checkpoint_path: str,
        output_path: str,
        output_mode: str = "complete"
    ) -> StreamingQuery:
        """
        Write streaming DataFrame to MinIO via local temp directory
        
        Args:
            streaming_df: Streaming DataFrame to write
            checkpoint_path: Checkpoint location
            output_path: Output path in MinIO
            output_mode: Output mode (complete, update, append)
        
        Returns:
            StreamingQuery object
        """
        import os
        import time
        
        try:
            # Use memory sink for Complete mode, then convert to batch and save
            # For Complete mode, we need to use memory sink
            import time
            
            # Collect streaming results using memory sink
            query_name = f"query_{int(time.time() * 1000)}"
            logger.info(f"Writing streaming data to memory table: {query_name}")
            
            query = streaming_df.writeStream \
                .outputMode(output_mode) \
                .format("memory") \
                .queryName(query_name) \
                .option("checkpointLocation", checkpoint_path) \
                .trigger(once=True) \
                .start()
            
            # Wait for query to complete
            query.awaitTermination()
            
            # Get results from memory table
            from pyspark.sql import SparkSession
            spark = SparkSession.getActiveSession()
            if spark is None:
                raise RuntimeError("No active Spark session")
            
            # Read from memory table
            result_df = spark.table(query_name)
            
            # Convert to pandas and save
            import pandas as pd
            pandas_df = result_df.toPandas()
            
            # Save to output directory
            os.makedirs(Config.OUTPUT_DIR, exist_ok=True)
            output_file = os.path.join(Config.OUTPUT_DIR, output_path)
            pandas_df.to_csv(output_file, index=False)
            logger.info(f"Saved report to {output_file}")
            
            # Upload to MinIO if available
            if self.available:
                from io import BytesIO
                csv_buffer = BytesIO()
                pandas_df.to_csv(csv_buffer, index=False, encoding='utf-8')
                csv_buffer.seek(0)
                
                # Upload to MinIO
                full_object_name = f"{Config.OUTPUT_BASE_PATH}/{output_path}"
                
                self.minio_client.client.put_object(
                    Config.MINIO_BUCKET,
                    full_object_name,
                    csv_buffer,
                    length=csv_buffer.getbuffer().nbytes,
                    content_type='text/csv'
                )
                
                logger.info(f"Successfully saved {full_object_name} to MinIO")
            else:
                logger.info("MinIO not available, saved to local output directory only")
            
            # Clean up memory table
            try:
                spark.sql(f"DROP TABLE IF EXISTS {query_name}")
            except:
                pass
            
            return query
            
            
            return query
            
        except Exception as e:
            logger.error(f"Error writing streaming data to MinIO: {e}")
            raise
