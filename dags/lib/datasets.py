"""
Airflow Datasets for cross-DAG data-aware scheduling.
"""
from airflow.datasets import Dataset

anonymized_unic_patient_index = Dataset("s3a://yellow-prd/anonymized/unic/patient_index")
curated_softpath_hl7_oru_r01_obx_parsing_reports_delta = Dataset("s3a://red-prd/curated/softpath/hl7/oru_r01/obx_parsing/reports_delta")
