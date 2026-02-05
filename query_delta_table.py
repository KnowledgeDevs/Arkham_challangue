"""
Example script to query the nuclear outages Delta table
"""
from deltalake import DeltaTable
import pandas as pd

# Load the Delta table
delta_table = DeltaTable("data/nuclear_outages_delta")

# Get table schema
print("=" * 60)
print("DELTA TABLE SCHEMA")
print("=" * 60)
print(delta_table.schema())
print()

# Get table metadata
print("=" * 60)
print("DELTA TABLE METADATA")
print("=" * 60)
print(f"Version: {delta_table.version()}")
print(f"Files: {len(delta_table.files())}")
print()

# Convert to pandas and show statistics
print("=" * 60)
print("DATA PREVIEW")
print("=" * 60)
df = delta_table.to_pandas()
print(f"Total rows: {len(df)}")
print(f"Columns: {df.columns.tolist()}")
print()
print("First 10 rows:")
print(df.head(10))
print()

# Show statistics for numeric columns
print("=" * 60)
print("STATISTICS")
print("=" * 60)
print(df[['capacity', 'outage', 'percentOutage']].describe())
print()

# Show recent outages (last 7 days)
print("=" * 60)
print("RECENT OUTAGES (Last 7 days)")
print("=" * 60)
df['period'] = pd.to_datetime(df['period'])
recent = df.nlargest(7, 'period')
print(recent[['period', 'capacity', 'outage', 'percentOutage']])
