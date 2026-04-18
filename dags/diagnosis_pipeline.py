"""
Diagnosis Pipeline DAG

Orchestrates mass patient diagnosis through MedGemma AI:
1. Load batch from database
2. For each patient: preprocess -> inference -> confidence scoring
3. Update results in database
4. Notify completion
"""

import os
import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import PythonOperator

import sqlalchemy as sa
from sqlalchemy import create_engine, text

DB_URL = os.getenv("MEDDIAGNOSE_DB_URL", "postgresql+psycopg2://meddiagnose:meddiagnose@localhost:5432/meddiagnose")

default_args = {
    "owner": "meddiagnose",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="diagnosis_pipeline",
    default_args=default_args,
    description="Process batch patient diagnoses through MedGemma AI",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=5,
    tags=["meddiagnose", "diagnosis", "ai"],
) as dag:

    @task
    def load_batch(batch_id: int, **kwargs):
        """Load all queued diagnoses for this batch."""
        engine = create_engine(DB_URL)
        with engine.begin() as conn:
            conn.execute(text(
                "UPDATE batches SET status = 'processing' WHERE id = :bid"
            ), {"bid": batch_id})

            rows = conn.execute(text("""
                SELECT d.id as diagnosis_id, d.patient_id, d.specialty, d.priority,
                       p.first_name, p.last_name, p.clinical_notes, p.symptoms,
                       p.medical_history, p.medications, p.media_files
                FROM diagnoses d
                JOIN patients p ON p.id = d.patient_id
                WHERE d.batch_id = :bid AND d.status = 'queued'
                ORDER BY d.id
            """), {"bid": batch_id}).mappings().all()

            patients = []
            for row in rows:
                patients.append({
                    "diagnosis_id": row["diagnosis_id"],
                    "patient_id": row["patient_id"],
                    "specialty": row["specialty"] or "general",
                    "priority": row["priority"],
                    "clinical_notes": row["clinical_notes"] or "",
                    "symptoms": row["symptoms"] or [],
                    "medical_history": row["medical_history"] or {},
                    "medications": row["medications"] or [],
                    "image_paths": row["media_files"] or [],
                })

        engine.dispose()
        return {"batch_id": batch_id, "patients": patients, "total": len(patients)}

    @task
    def get_patients_list(batch_data: dict):
        """Extract patients list for task mapping (Airflow expand requires full XCom, not nested key)."""
        return batch_data["patients"]

    @task
    def run_inference(patient_data: dict, **kwargs):
        """Run MedGemma inference on a single patient."""
        from plugins.medgemma_operator import MedGemmaInferenceOperator

        has_images = bool(patient_data.get("image_paths"))
        model_variant = "4b" if has_images else "27b"

        operator = MedGemmaInferenceOperator(
            task_id=f"inference_{patient_data['diagnosis_id']}",
            patient_data=patient_data,
            model_variant=model_variant,
            specialty=patient_data.get("specialty", "general"),
        )

        result = operator.execute(context=kwargs)
        result["diagnosis_id"] = patient_data["diagnosis_id"]
        result["patient_id"] = patient_data["patient_id"]
        return result

    @task
    def store_results(results: list[dict], batch_id: int, **kwargs):
        """Write AI results back to the database."""
        engine = create_engine(DB_URL)
        processed = 0
        flagged = 0
        failed = 0

        with engine.begin() as conn:
            for result in results:
                try:
                    status = "pending_review" if result.get("needs_review") else "pending_review"
                    if result.get("needs_review"):
                        flagged += 1

                    conn.execute(text("""
                        UPDATE diagnoses SET
                            status = :status,
                            ai_diagnosis = :diagnosis,
                            ai_reasoning = :reasoning,
                            ai_confidence = :confidence,
                            ai_model_version = :model_version,
                            ai_findings = :findings,
                            ai_raw_response = :raw_response,
                            updated_at = NOW()
                        WHERE id = :diagnosis_id
                    """), {
                        "status": status,
                        "diagnosis": result.get("diagnosis", ""),
                        "reasoning": result.get("reasoning", ""),
                        "confidence": result.get("confidence", 0),
                        "model_version": result.get("model_version", ""),
                        "findings": json.dumps(result.get("findings", [])),
                        "raw_response": json.dumps(result),
                        "diagnosis_id": result["diagnosis_id"],
                    })
                    processed += 1
                except Exception as e:
                    failed += 1
                    conn.execute(text("""
                        UPDATE diagnoses SET status = 'queued', ai_reasoning = :err, updated_at = NOW()
                        WHERE id = :diagnosis_id
                    """), {"err": str(e), "diagnosis_id": result["diagnosis_id"]})

            final_status = "completed" if failed == 0 else "partially_completed"
            conn.execute(text("""
                UPDATE batches SET
                    status = :status,
                    processed_count = :processed,
                    failed_count = :failed,
                    flagged_count = :flagged,
                    completed_at = NOW(),
                    updated_at = NOW()
                WHERE id = :bid
            """), {
                "status": final_status,
                "processed": processed,
                "failed": failed,
                "flagged": flagged,
                "bid": batch_id,
            })
        engine.dispose()
        return {"processed": processed, "failed": failed, "flagged": flagged, "status": final_status}

    @task
    def notify_completion(summary: dict, batch_id: int, **kwargs):
        """Log completion. In production, this sends push notifications."""
        print(f"Batch {batch_id} complete: {json.dumps(summary)}")
        return summary

    batch_data = load_batch(batch_id="{{ dag_run.conf.get('batch_id', 0) | int }}")
    patients_list = get_patients_list(batch_data)
    inference_results = run_inference.expand(patient_data=patients_list)
    summary = store_results(results=inference_results, batch_id=batch_data["batch_id"])
    notify_completion(summary=summary, batch_id=batch_data["batch_id"])
