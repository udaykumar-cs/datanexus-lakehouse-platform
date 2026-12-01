from airflow.models import DagRun, TaskInstance
from airflow.utils.session import create_session

with create_session() as session:
    runs = session.query(DagRun).filter(DagRun.dag_id == 'datanexus_enterprise_pipeline').order_by(DagRun.execution_date.desc()).limit(3).all()
    for r in runs:
        print(f"=== DAG RUN: {r.run_id} | STATE: {r.state} ===")
        tis = session.query(TaskInstance).filter(TaskInstance.dag_id == r.dag_id, TaskInstance.run_id == r.run_id).all()
        for ti in tis:
            print(f"  [{ti.state}] {ti.task_id} (duration: {ti.duration}s)")
