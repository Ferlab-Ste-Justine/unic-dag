"""
Curated + anonymized UNIC patient index, then the identifier ETLs. Publishes the patient index dataset on success.
"""
from datetime import timedelta

from airflow import DAG
from airflow.models import Param

from lib.config import DEFAULT_ARGS, DEFAULT_PARAMS, DEFAULT_START_DATE, CONFIG_FILE, JAR, SPARK_FAILURE_MSG
from lib.datasets import anonymized_unic_patient_index
from lib.slack import Slack
from lib.tasks.identifiers import identifiers_task, pending_rows_task
from lib.tasks.qa import CURATED_PATIENT_INDEX_POST_TESTS
from tasks import create_tasks

DOC = """
# Curated UNIC DAG

### Tasks
1. `curated_unic_patient_index` and its QA tests.
2. `anonymized_unic_patient_index`, which publishes the patient index dataset.
3. After the curated patient index, the identifier ETLs, in parallel, each followed by its `_pending_rows` QA task.

### Window of the identifier ETLs
The run's data interval shifted back 1 day: the HL7 messages of a day are parsed the next day at 01:00, so the last
day of the interval is not complete yet. The Monday, Tuesday and Friday runs read Friday to Sunday, Monday, and Tuesday
to Thursday.
"""

IDENTIFIERS_DESTINATIONS = {
    "curated_unic_identifiers_pathology": "skip_pathology",
    "curated_unic_identifiers_medical_imaging": "skip_medical_imaging",
    "curated_unic_identifiers_external_clinic": "skip_external_clinic",
}
IDENTIFIERS_START_DATE = "{{ (data_interval_start - macros.timedelta(days=1)).isoformat() }}"
IDENTIFIERS_END_DATE = "{{ (data_interval_end - macros.timedelta(days=1)).isoformat() }}"

TIMEOUT_HOURS = 2

CONFIG = {
    "steps": [
        {
            "destination_zone": "red",
            "destination_subzone": "curated",
            "main_class": "bio.ferlab.ui.etl.red.curated.Main",
            "multiple_main_methods": True,
            "datasets": [
                {"dataset_id": "curated_unic_patient_index", "cluster_type": "large", "run_type": "initial", "pass_date": False, "dependencies": []}
            ],
            "post_tests": CURATED_PATIENT_INDEX_POST_TESTS
        },
        {
            "destination_zone": "yellow",
            "destination_subzone": "anonymized",
            "main_class": "bio.ferlab.ui.etl.yellow.anonymized.Main",
            "multiple_main_methods": False,
            "datasets": [
                {"dataset_id": "anonymized_unic_patient_index", "cluster_type": "medium", "run_type": "initial", "pass_date": False, "dependencies": []}
            ],
            "post_tests": [
                {"name": "equal_counts", "destinations": ["anonymized_unic_patient_index"], "cluster_type": "xsmall"}
            ]
        }
    ]
}

args = DEFAULT_ARGS.copy()
args["execution_timeout"] = timedelta(hours=3 / 4 * TIMEOUT_HOURS)

params = DEFAULT_PARAMS.copy()
params.update({skip_param: Param(False, type="boolean", description=f"Skip {destination}. Default: False")
               for destination, skip_param in IDENTIFIERS_DESTINATIONS.items()})

dag = DAG(
    dag_id="curated_unic",
    doc_md=DOC,
    schedule="15 6 * * 1,2,5",
    params=params,
    default_args=args,
    start_date=DEFAULT_START_DATE,
    concurrency=3,
    catchup=False,
    max_active_runs=1,
    tags=["curated"],
    dagrun_timeout=timedelta(hours=TIMEOUT_HOURS),
    is_paused_upon_creation=True,
    on_failure_callback=Slack.notify_dag_failure
)

with dag:
    create_tasks(dag=dag, dag_config=CONFIG, config_file=CONFIG_FILE, jar=JAR, resource="unic",
                 spark_failure_msg=SPARK_FAILURE_MSG)
    dag.get_task("anonymized.end_anonymized_unic").outlets = [anonymized_unic_patient_index]

    for identifiers_destination, skip_param in IDENTIFIERS_DESTINATIONS.items():
        identifiers = identifiers_task(
            identifiers_destination,
            start_date=IDENTIFIERS_START_DATE,
            end_date=IDENTIFIERS_END_DATE,
            skip="{% if params." + skip_param + " != True %}{% else %}True{% endif %}"
        )
        dag.task_group_dict["curated"] >> identifiers >> pending_rows_task(identifiers_destination, skip_on_failure=True)
