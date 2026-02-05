"""
EIA Nuclear Outages Data Pipeline
Extracts nuclear outage data from EIA API with pagination support,
stores in Parquet format, and provides basic analysis capabilities.

Author: Kevin - Le
Date: 2024-06-15
Memory constraint: 10,000 rows per execution
"""

import os
import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime
from typing import Optional, Dict, List
import logging
from pathlib import Path
import json
from dotenv import load_dotenv
from deltalake import write_deltalake, DeltaTable
import time
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Load environment variables from .env file
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class EIANuclearPipeline:
    """
    Pipeline for extracting and processing EIA nuclear outages data.
    Handles API authentication, pagination, and efficient data storage.
    """
    
    BASE_URL = "https://api.eia.gov/v2"
    MAX_ROWS_PER_EXECUTION = 10000
    CHUNK_SIZE = 5000  # API limit per request
    MAX_RETRIES = 3
    RETRY_BACKOFF_FACTOR = 1  # Exponential backoff: 1s, 2s, 4s
    REQUIRED_FIELDS = ['capacity', 'outage', 'percentOutage', 'period']

    def __init__(self, api_key: Optional[str] = None, output_dir: str = "./data"):
        """
        Initialize the pipeline.

        Args:
            api_key: EIA API key. If None, reads from EIA_API_KEY environment variable
            output_dir: Directory to store output Parquet files
        """
        self.api_key = api_key or os.getenv('EIA_API_KEY')
        if not self.api_key:
            raise ValueError(
                "API key required. Set EIA_API_KEY environment variable or pass api_key parameter"
            )

        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

        # Configure session with retry strategy
        self.session = self._create_session_with_retries()

    def _create_session_with_retries(self) -> requests.Session:
        """Create a requests session with automatic retry on failure."""
        session = requests.Session()
        retry_strategy = Retry(
            total=self.MAX_RETRIES,
            backoff_factor=self.RETRY_BACKOFF_FACTOR,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    def _build_url(self, endpoint: str) -> str:
        """Build complete API URL."""
        url = f"{self.BASE_URL}/{endpoint}"
        return url
    
    def fetch_nuclear_outages(
        self,
        frequency: str = "daily",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        max_rows: Optional[int] = None
    ) -> pd.DataFrame:
        """
        Fetch nuclear outages data from EIA API with pagination.

        Args:
            frequency: Data frequency ('daily' for nuclear outages)
            start_date: Start date filter (format: YYYY-MM-DD)
            end_date: End date filter (format: YYYY-MM-DD)
            max_rows: Maximum rows to fetch (default: MAX_ROWS_PER_EXECUTION)

        Returns:
            DataFrame with nuclear outages data
        """
        max_rows = max_rows or self.MAX_ROWS_PER_EXECUTION

        # Nuclear outages endpoint - provides daily facility and generator-level U.S. outage reports
        endpoint = "nuclear-outages/us-nuclear-outages/data/"
        
        all_data = []
        offset = 0
        total_fetched = 0
        
        while total_fetched < max_rows:
            # Calculate how many rows to fetch in this iteration
            length = min(self.CHUNK_SIZE, max_rows - total_fetched)
            
            params = {
                'api_key': self.api_key,
                'frequency': frequency,
                # Nuclear outages data fields
                'data[0]': 'capacity',        # Total nuclear capacity in megawatts
                'data[1]': 'outage',          # Outage capacity in megawatts
                'data[2]': 'percentOutage',   # Percent of capacity under outage
                'sort[0][column]': 'period',
                'sort[0][direction]': 'desc',
                'offset': offset,
                'length': length
            }

            # Add date filters if provided
            if start_date:
                params['start'] = start_date
            if end_date:
                params['end'] = end_date

            try:
                logger.info(f"Fetching rows {offset} to {offset + length}")

                response = self.session.get(
                    self._build_url(endpoint),
                    params=params,
                    timeout=30
                )
                response.raise_for_status()
                
                data = response.json()
                
                # Validate response structure
                if 'response' not in data or 'data' not in data['response']:
                    logger.warning("Unexpected API response structure")
                    break
                
                rows = data['response']['data']
                
                if not rows:
                    logger.info("No more data available")
                    break
                
                all_data.extend(rows)
                total_fetched += len(rows)
                offset += length
                
                # Check if we've reached the end
                total_available = int(data['response'].get('total', 0))
                if total_fetched >= total_available:
                    logger.info(f"Fetched all available data: {total_fetched} rows")
                    break
                    
            except requests.exceptions.RequestException as e:
                logger.error(f"API request failed: {e}")
                break
            except json.JSONDecodeError as e:
                logger.error(f"Failed to parse API response: {e}")
                break
        
        logger.info(f"Total rows fetched: {total_fetched}")
        
        if not all_data:
            logger.warning("No data fetched")
            return pd.DataFrame()
        
        return pd.DataFrame(all_data)
    
    def save_to_parquet(
        self,
        df: pd.DataFrame,
        filename: Optional[str] = None,
        partition_cols: Optional[List[str]] = None
    ) -> Path:
        """
        Save DataFrame to Parquet format with optional partitioning.
        
        Args:
            df: DataFrame to save
            filename: Output filename (auto-generated if None)
            partition_cols: Columns to partition by
            
        Returns:
            Path to saved file/directory
        """
        if df.empty:
            raise ValueError("Cannot save empty DataFrame")
        
        if filename is None:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"nuclear_outages_{timestamp}.parquet"
        
        output_path = self.output_dir / filename
        
        # Convert to PyArrow Table for better control
        table = pa.Table.from_pandas(df)
        
        if partition_cols:
            # Partitioned write
            pq.write_to_dataset(
                table,
                root_path=str(output_path),
                partition_cols=partition_cols,
                compression='snappy'
            )
            logger.info(f"Data saved to partitioned dataset: {output_path}")
        else:
            # Single file write
            pq.write_table(
                table,
                str(output_path),
                compression='snappy'
            )
            logger.info(f"Data saved to: {output_path}")
        
        return output_path
    
    def load_from_parquet(self, path: Path) -> pd.DataFrame:
        """Load data from Parquet file or dataset."""
        if path.is_dir():
            # Load partitioned dataset
            dataset = pq.ParquetDataset(str(path))
            return dataset.read().to_pandas()
        else:
            # Load single file
            return pd.read_parquet(str(path))

    def save_to_delta(
        self,
        df: pd.DataFrame,
        table_name: Optional[str] = None,
        mode: str = "overwrite",
        partition_by: Optional[List[str]] = None
    ) -> Path:
        """
        Save DataFrame to Delta Lake format.

        Args:
            df: DataFrame to save
            table_name: Delta table name (auto-generated if None)
            mode: Write mode - "error", "append", "overwrite", "ignore"
            partition_by: Columns to partition by

        Returns:
            Path to saved Delta table
        """
        if df.empty:
            raise ValueError("Cannot save empty DataFrame")

        if table_name is None:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            table_name = f"nuclear_outages_delta_{timestamp}"

        delta_path = self.output_dir / table_name

        # Write to Delta Lake
        write_deltalake(
            str(delta_path),
            df,
            mode=mode,
            partition_by=partition_by
        )

        logger.info(f"Delta table saved to: {delta_path}")
        logger.info(f"Write mode: {mode}")
        if partition_by:
            logger.info(f"Partitioned by: {partition_by}")

        return delta_path

    def load_from_delta(self, path: Path) -> pd.DataFrame:
        """Load data from Delta table."""
        dt = DeltaTable(str(path))
        return dt.to_pandas()

    def analyze_outages(self, df: pd.DataFrame) -> Dict:
        """
        Perform basic analysis on nuclear outages data.
        
        Args:
            df: DataFrame with outages data
            
        Returns:
            Dictionary with analysis results
        """
        if df.empty:
            return {"error": "Empty DataFrame"}
        
        analysis = {
            "total_records": len(df),
            "date_range": {
                "start": df['period'].min() if 'period' in df.columns else None,
                "end": df['period'].max() if 'period' in df.columns else None
            },
            "columns": df.columns.tolist(),
            "memory_usage_mb": df.memory_usage(deep=True).sum() / 1024 / 1024,
            "null_counts": df.isnull().sum().to_dict()
        }
        
        # Add column-specific statistics
        numeric_cols = df.select_dtypes(include=['number']).columns
        if len(numeric_cols) > 0:
            analysis["numeric_summary"] = df[numeric_cols].describe().to_dict()
        
        return analysis
    
    def query_data(
        self,
        df: pd.DataFrame,
        filters: Optional[Dict] = None,
        columns: Optional[List[str]] = None
    ) -> pd.DataFrame:
        """
        Query data with filters and column selection.
        
        Args:
            df: Source DataFrame
            filters: Dictionary of column:value pairs for filtering
            columns: List of columns to return
            
        Returns:
            Filtered DataFrame
        """
        result = df.copy()
        
        # Apply filters
        if filters:
            for col, value in filters.items():
                if col in result.columns:
                    if isinstance(value, list):
                        result = result[result[col].isin(value)]
                    else:
                        result = result[result[col] == value]
        
        # Select columns
        if columns:
            valid_cols = [col for col in columns if col in result.columns]
            result = result[valid_cols]
        
        return result


def main():
    """
    Example usage of the pipeline.

    API Structure:
    - Endpoint: /v2/nuclear-outages/us-nuclear-outages/data/
    - Frequency: daily (nuclear outages are reported daily)
    - Data: facility and generator-level U.S. outage reports with capacity and outage information
    """

    # Initialize pipeline (API key from environment variable)
    pipeline = EIANuclearPipeline()

    # Extract data - nuclear outages use daily frequency
    logger.info("Starting data extraction...")
    df = pipeline.fetch_nuclear_outages(
        frequency='daily',
        max_rows=10000  # Memory constraint
    )
    
    if df.empty:
        logger.warning("No data extracted")
        return
    
    # Display basic info
    logger.info(f"Extracted {len(df)} rows, {len(df.columns)} columns")
    logger.info(f"Columns: {df.columns.tolist()}")
    
    # Perform analysis
    logger.info("Performing analysis...")
    analysis = pipeline.analyze_outages(df)
    logger.info(f"Analysis results: {json.dumps(analysis, indent=2, default=str)}")
    
    # Save to Parquet
    logger.info("Saving to Parquet...")
    parquet_path = pipeline.save_to_parquet(df)
    logger.info(f"Data saved successfully to {parquet_path}")

    # Save to Delta Lake format
    logger.info("Saving to Delta table...")
    delta_path = pipeline.save_to_delta(
        df,
        table_name="nuclear_outages_delta",
        mode="overwrite"
    )
    logger.info(f"Delta table saved successfully to {delta_path}")

    # Example query
    logger.info("Example query - filtering data...")
    if 'period' in df.columns:
        # Filter for most recent period
        recent_data = pipeline.query_data(
            df,
            filters={'period': df['period'].max()}
        )
        logger.info(f"Filtered data: {len(recent_data)} rows")
        logger.info(f"Sample columns: {recent_data.columns.tolist()[:5]}")
    
    logger.info("Pipeline execution completed successfully")


if __name__ == "__main__":
    main()
