import os
import sys
from pathlib import Path
from datetime import datetime, timezone

# Setup paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow.models import DagBag

print("Loading DagBag from /opt/airflow/dags...")
dagbag = DagBag("/opt/airflow/dags", include_examples=False)
dag = dagbag.get_dag("datanexus_enterprise_pipeline")

if not dag:
    print("ERROR: DAG datanexus_enterprise_pipeline not found in DagBag!")
    print("IMPORT ERRORS:", dagbag.import_errors)
    sys.exit(1)

print(f"Found DAG '{dag.dag_id}'. Starting native DAG execution...")
dag.test()
print("AIRFLOW_DAG_E2E_FINISHED_SUCCESS")
