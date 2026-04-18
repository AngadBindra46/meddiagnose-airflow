# meddiagnose-airflow

Apache Airflow DAGs and plugins for batch medical diagnosis processing in the MedDiagnose platform.

## DAGs

### diagnosis_pipeline

Main batch processing pipeline:

```
Ingest -> Preprocess -> MedGemma Inference -> Confidence Scoring -> Store Results
```

Triggered when a batch CSV/XLSX is uploaded via the API. Processes each patient row through the MedGemma AI model and stores structured diagnosis results.

### quality_check

Hourly quality validation:
- Flags low-confidence diagnoses for manual review
- Recovers stuck/failed jobs
- Collects pipeline metrics

## Plugins

### MedGemma Operator

Custom Airflow operator (`plugins/medgemma_operator.py`) that wraps the `meddiagnose-ml` inference library for use in DAG tasks.

```python
from plugins.medgemma_operator import MedGemmaOperator

diagnose_task = MedGemmaOperator(
    task_id="run_inference",
    symptoms="{{ task_instance.xcom_pull('preprocess') }}",
    clinical_notes="...",
)
```

## Quick Start

```bash
# Using Docker Compose
docker compose up -d

# Airflow UI available at http://localhost:8080
# Default credentials: airflow / airflow
```

## Dependencies

This repo depends on:
- [meddiagnose-ml](https://github.com/AngadBindra46/meddiagnose-ml) -- ML inference library (install via `pip install git+https://github.com/AngadBindra46/meddiagnose-ml.git`)

## Project Structure

```
dags/
  diagnosis_pipeline.py   # Main batch diagnosis DAG
  quality_check.py        # Hourly quality validation DAG
plugins/
  medgemma_operator.py    # Custom Airflow operator for MedGemma
docker-compose.yaml       # Airflow + dependencies
```

## Related Repos

- [meddiagnose-api](https://github.com/AngadBindra46/meddiagnose-api) -- Backend API (triggers DAGs)
- [meddiagnose-ml](https://github.com/AngadBindra46/meddiagnose-ml) -- ML inference library
- [meddiagnose-infra](https://github.com/AngadBindra46/meddiagnose-infra) -- Infrastructure configs
