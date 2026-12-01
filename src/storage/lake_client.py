"""
DataNexus AI - Data Lake Storage Client (AWS S3 & Local Parquet Equivalent)
Supports Bronze (Raw), Silver (Cleaned/Enriched), and Gold (Aggregated) layers
with Snappy-compressed Parquet and strict disk space management.
"""
import os
import shutil
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent.parent
DATA_DIR = BASE_DIR / "data"

class DataLakeClient:
    def __init__(self, mode=None):
        self.mode = mode or os.getenv("STORAGE_MODE", "local")
        self.bucket = os.getenv("S3_BUCKET_NAME", "datanexus-lake")
        self.base_data_dir = DATA_DIR

    def _get_layer_dir(self, layer: str) -> Path:
        layer_clean = layer.lower().strip("/")
        layer_path = self.base_data_dir / layer_clean
        layer_path.mkdir(parents=True, exist_ok=True)
        return layer_path

    def write_parquet(self, df: pd.DataFrame, layer: str, table_name: str, partition_cols=None) -> str:
        """
        Writes DataFrame to Data Lake layer in Snappy compressed Parquet.
        AWS S3 Equivalent: s3://datanexus-lake/{layer}/{table_name}/data.parquet
        """
        layer_dir = self._get_layer_dir(layer)
        target_dir = layer_dir / table_name
        target_dir.mkdir(parents=True, exist_ok=True)

        file_path = target_dir / f"{table_name}.parquet"
        
        # Convert to PyArrow Table with Snappy compression for maximum space efficiency
        table = pa.Table.from_pandas(df)
        if partition_cols:
            pq.write_to_dataset(
                table,
                root_path=str(target_dir),
                partition_cols=partition_cols,
                compression='snappy'
            )
            print(f"[DataLake] Wrote partitioned dataset to {layer}/{table_name}")
            return str(target_dir)
        else:
            tmp_path = target_dir / f"{table_name}.parquet.tmp"
            pq.write_table(table, str(tmp_path), compression='snappy')
            os.replace(tmp_path, file_path)
            size_kb = os.path.getsize(file_path) / 1024
            print(f"[DataLake] Wrote {len(df)} records ({size_kb:.2f} KB) to {layer}/{table_name}.parquet")
            return str(file_path)

    def read_parquet(self, layer: str, table_name: str) -> pd.DataFrame:
        """
        Reads Parquet dataset from the specified Data Lake layer.
        """
        layer_dir = self._get_layer_dir(layer)
        target_path = layer_dir / table_name
        file_path = target_path / f"{table_name}.parquet"

        if file_path.exists():
            try:
                return pd.read_parquet(file_path)
            except Exception as e:
                print(f"[DataLake] Warning: Corrupted file at {file_path} ({e}). Returning empty DataFrame.")
                return pd.DataFrame()
        elif target_path.exists():
            try:
                return pd.read_parquet(target_path)
            except Exception as e:
                print(f"[DataLake] Warning: Corrupted dataset at {target_path} ({e}). Returning empty DataFrame.")
                return pd.DataFrame()
        else:
            raise FileNotFoundError(f"Dataset {table_name} not found in layer {layer}")

    def list_layer_contents(self, layer: str):
        """Lists datasets in a given layer with disk footprints."""
        layer_dir = self._get_layer_dir(layer)
        items = []
        for p in layer_dir.glob("**/*.parquet"):
            items.append({
                "layer": layer,
                "file": p.name,
                "path": str(p.relative_to(self.base_data_dir)),
                "size_kb": round(os.path.getsize(p) / 1024, 2)
            })
        return items

    def get_lake_summary(self):
        """Calculates total disk usage across all lake layers."""
        layers = ["bronze", "silver", "gold", "temp"]
        summary = {}
        total_kb = 0
        for layer in layers:
            files = self.list_layer_contents(layer)
            layer_kb = sum(f["size_kb"] for f in files)
            summary[layer] = {
                "file_count": len(files),
                "total_size_kb": round(layer_kb, 2)
            }
            total_kb += layer_kb
        summary["total_lake_size_mb"] = round(total_kb / 1024, 2)
        return summary

if __name__ == "__main__":
    lake = DataLakeClient()
    # Test with dummy data
    test_df = pd.DataFrame({
        "transaction_id": ["tx_101", "tx_102"],
        "user_id": ["USR_1001", "USR_1002"],
        "amount": [199.99, 49.50]
    })
    path = lake.write_parquet(test_df, "bronze", "sample_test")
    read_back = lake.read_parquet("bronze", "sample_test")
    print("Lake read-back test shape:", read_back.shape)
    print("Lake Disk Summary:", lake.get_lake_summary())
