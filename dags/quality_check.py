"""
Quality Check DAG

Post-diagnosis validation that runs after the main pipeline completes.
Checks for anomalies, consistency issues, and generates quality metrics.
"""

import os
import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from sqlalchemy import create_engine, text

DB_URL = os.getenv("MEDDIAGNOSE_DB_URL", "postgresql+psycopg2://meddiagnose:meddiagnose@localhost:5432/meddiagnose")

default_args = {
    "owner": "meddiagnose",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="quality_check",
    default_args=default_args,
    description="Post-diagnosis quality validation and anomaly detection",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["meddiagnose", "quality"],
) as dag:

    @task
    def check_low_confidence(**kwargs):
        """Flag diagnoses with unusually low confidence for manual triage."""
        engine = create_engine(DB_URL)
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT id, patient_id, ai_confidence, ai_diagnosis
                FROM diagnoses
                WHERE status = 'pending_review'
                  AND ai_confidence IS NOT NULL
                  AND ai_confidence < 0.5
                  AND updated_at > NOW() - INTERVAL '2 hours'
                ORDER BY ai_confidence ASC
                LIMIT 100
            """)).mappings().all()

        engine.dispose()
        return {"low_confidence_count": len(rows), "ids": [r["id"] for r in rows]}

    @task
    def check_processing_stuck(**kwargs):
        """Find diagnoses stuck in 'processing' for more than 30 minutes."""
        engine = create_engine(DB_URL)
        with engine.begin() as conn:
            rows = conn.execute(text("""
                SELECT id, patient_id, batch_id
                FROM diagnoses
                WHERE status = 'processing'
                  AND updated_at < NOW() - INTERVAL '30 minutes'
            """)).mappings().all()

            for row in rows:
                conn.execute(text(
                    "UPDATE diagnoses SET status = 'queued', ai_reasoning = 'Reset: stuck in processing' WHERE id = :id"
                ), {"id": row["id"]})

        engine.dispose()
        return {"stuck_count": len(rows), "reset_ids": [r["id"] for r in rows]}

    @task
    def generate_metrics(low_conf: dict, stuck: dict, **kwargs):
        """Generate quality report metrics."""
        metrics = {
            "timestamp": datetime.utcnow().isoformat(),
            "low_confidence_diagnoses": low_conf["low_confidence_count"],
            "stuck_processing_reset": stuck["stuck_count"],
        }
        print(f"Quality metrics: {json.dumps(metrics)}")
        return metrics

    low = check_low_confidence()
    stuck = check_processing_stuck()
    generate_metrics(low_conf=low, stuck=stuck)
