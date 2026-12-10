from datetime import timedelta, datetime

import pendulum
from airflow.models import Variable, Param
from lib.failure import task_on_failure_callback
from lib.slack import Slack

# DAGs config
ROOT = Variable.get('dags_path', '/opt/airflow/dags/repo/dags')
DAGS_CONFIG_PATH = f"{ROOT}/config"
EXTRACT_RESOURCE = '(.*)_config.json'
LOCAL_TZ = pendulum.timezone("America/Montreal")
DEFAULT_START_DATE = datetime(2021, 1, 1, tzinfo=LOCAL_TZ)
DEFAULT_TIMEOUT_HOURS = 4
DEFAULT_CONCURRENCY = 1
DEFAULT_VERSION = "latest"
DEFAULT_ARGS = {
    "owner": "unic",
    "depends_on_past": False,
    "on_failure_callback": task_on_failure_callback,
    "on_retry_callback": Slack.notify_task_retry,
    "retries": 3,
    "retry_delay": timedelta(minutes=3),
}
DEFAULT_PARAMS = {
    "branch": Param("master", type="string"),
    "version": Param(DEFAULT_VERSION, type="string")
}
SKIP_EXIT_CODE = 99

# Spark config
SPARK_BUCKET = "spark-prd"

# Spark jobs config
CONFIG_FILE = "config/prod.conf"
SPARK_FAILURE_MSG = "Spark job failed"
JAR = f's3a://{SPARK_BUCKET}/jars/unic-etl-{{{{ params.branch }}}}.jar'
MASTER_JAR = f's3a://{SPARK_BUCKET}/jars/unic-etl-master.jar'
DEFAULT_MULTIPLE_MAIN_METHODS = False
V4_SUBZONES = ["raw", "curated", "released", "enriched", "anonymized", "omop", "warehouse"]  # Subzones using ETL v4

# Connection config
MINIO_CONN_ID = "minio"
RED_MINIO_CONN_ID = "red_minio"
YELLOW_MINIO_CONN_ID = "yellow_minio"
GREEN_MINIO_CONN_ID = "green_minio"

# Date config
DATE = '{{ data_interval_end | ds }}'
UNDERSCORE_DATE = '{{ data_interval_end | ds | replace("-", "_") }}'

# Interval date config
# Need to call `.isoformat()` on both dates to convert date to 'T' separated ISO format for ETL.
INTERVAL_START_DATE = '{{ data_interval_start.isoformat() }}'
INTERVAL_END_DATE = '{{ data_interval_end.isoformat() }}'
LOGICAL_DATE = '{{ logical_date.isoformat() }}'

# Interval bound as yyyy-MM-dd day strings
INTERVAL_START_DAY = "{{ data_interval_start.in_timezone('America/Montreal').format('YYYY-MM-DD') }}"
INTERVAL_END_DAY = "{{ data_interval_end.in_timezone('America/Montreal').format('YYYY-MM-DD') }}"

# Version config
VERSION = '{{ params.version }}'
UNDERSCORE_VERSION = '{{ params.version | replace("-", "_") }}'

# Zones
CATALOG_ZONE = "yellow"

# Nominative bucket
NOMINATIVE_BUCKET = "red-prd"

# Catalog config
CATALOG_BUCKET = "yellow-prd"

# Released config
RELEASED_BUCKET = "green-prd"
RELEASED_PREFIX = "released"

# Published config
PUBLISHED_BUCKET = "green-prd"
PUBLISHED_PREFIX = "published"

# VNA imaging config
VNA_CLINIQUE_RED_BUCKET = "vna-clinique-red"
VNA_CLINIQUE_YELLOW_BUCKET = "vna-clinique-yellow"
DICOM_PREFIX = "dicoms"
NIFTI_PREFIX = "nifti"
NIFTI_SIDECARS_PREFIX = "nifti_sidecars"
NIFTI_REPORTS_PREFIX = "nifti_reports"
FREESURFER_STATS_PREFIX = "stats"
DCM2NIIX_VERSION = "1.0.20260416"

# QA tests config
QA_TEST_MAIN_CLASS = "bio.ferlab.ui.etl.qa.Main"
QA_TEST_CLUSTER_TYPE = "xsmall"
QA_TEST_SPARK_FAILURE_MSG = "Spark test job failed"
QA_TEST_RETRIES = 0

# Optimization config
OPTIMIZATION_MAIN_CLASS = "bio.ferlab.ui.etl.optimization.DeltaTableOptimization"
OPTIMIZATION_CLUSTER_TYPE = "small"
OPTIMIZATION_SPARK_FAILURE_MSG = "Spark optimization job failed"
OPTIMIZATION_RETRIES = 0
