"""Custom Airflow operator that runs MedGemma inference on a patient record."""

import json
import os
from airflow.models import BaseOperator


class MedGemmaInferenceOperator(BaseOperator):
    """
    Runs MedGemma inference for a single patient diagnosis.

    Accepts patient data (clinical notes, symptoms, image paths) and returns
    a structured diagnosis with confidence score.
    """

    template_fields = ("patient_data",)

    def __init__(
        self,
        patient_data: dict,
        model_variant: str = "4b",
        specialty: str = "general",
        confidence_threshold: float = 0.7,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.patient_data = patient_data
        self.model_variant = model_variant
        self.specialty = specialty
        self.confidence_threshold = confidence_threshold

    def execute(self, context):
        endpoint = os.getenv(f"MEDGEMMA_ENDPOINT_{self.model_variant.upper()}")

        if not endpoint:
            self.log.warning("MedGemma endpoint not configured — returning mock result for development")
            return self._mock_inference()

        from ml.inference.medgemma_client import MedGemmaClient
        client = MedGemmaClient(
            project_id=os.getenv("GCP_PROJECT_ID"),
            location=os.getenv("VERTEX_AI_LOCATION", "us-central1"),
            endpoint_id=endpoint,
        )

        result = client.diagnose(
            clinical_notes=self.patient_data.get("clinical_notes", ""),
            symptoms=self.patient_data.get("symptoms", []),
            image_paths=self.patient_data.get("image_paths", []),
            medical_history=self.patient_data.get("medical_history", {}),
            specialty=self.specialty,
        )

        result["needs_review"] = result.get("confidence", 0) < self.confidence_threshold
        return result

    def _mock_inference(self):
        """Development mock when MedGemma is not configured."""
        return {
            "diagnosis": "Mock diagnosis — MedGemma endpoint not configured",
            "reasoning": "This is a placeholder result for development. Configure MEDGEMMA_ENDPOINT_4B or MEDGEMMA_ENDPOINT_27B to enable real inference.",
            "confidence": 0.85,
            "findings": [
                {"finding": "Development mode active", "severity": "info"},
            ],
            "model_version": f"medgemma-{self.model_variant}-mock",
            "needs_review": False,
        }
