from typing import List

from airflow import DAG

from lib.config import QA_TEST_MAIN_CLASS, QA_TEST_CLUSTER_TYPE, QA_TEST_SPARK_FAILURE_MSG, \
    QA_TEST_RETRIES, INTERVAL_START_DAY
from lib.operators.spark import SparkOperator

# The QA tests of curated_unic_patient_index, run after it by every DAG that rebuilds it (curated_unic, curated_cscmed)
CURATED_PATIENT_INDEX_POST_TESTS = [
    {"name": "patient_index_valid_unic_id_mapping", "destinations": ["curated_unic_patient_index"], "cluster_type": "xsmall"},
    {"name": "patient_index_valid_num_occurences", "destinations": ["curated_unic_patient_index"], "cluster_type": "xsmall"},
    {"name": "patient_index_greater_or_equal_counts", "destinations": ["curated_unic_patient_index"], "cluster_type": "xsmall"}
]


def test(test_name: str, destinations: List[str], resource: str, zone: str, subzone: str,
         config_file: str, jar: str, dag: DAG, cluster_type : str = QA_TEST_CLUSTER_TYPE,
         task_id_suffix: str = None, blocking: bool = True, pass_date: bool = False) -> SparkOperator:
    """
    Create QA test task.

    :param test_name: Name of the QA test and the entrypoint of the test in the Main class.
    :param destinations: List of destinations to test.
    :param resource: Resource name, e.g.'softpath'.
    :param zone: Zone of the destinations tested: 'red', 'yellow' or 'green'.
    :param subzone: Subzone of the destinations tested, e.g. 'anonymized'.
    :param config_file: Path of the ETL configuration file.
    :param jar: Path of the Spark jar.
    :param dag: Reference to the DAG.
    :param cluster_type: Spark cluster size to run the test on.
    :param task_id_suffix: Optional discriminator appended to the task id. Lets several test entries
                           have the same test name.
    :param blocking: If False, a failure notifies Slack and skips the task instead of failing it, so the next tasks can run.
    :param pass_date: If True, passes the run's date to the test: --date, the first day of the run's data interval.
    :return: SparkOperator task instance of the QA test.
    """
    task_id = "_".join([subzone, resource, test_name] + ([task_id_suffix] if task_id_suffix else []))

    args = [
        test_name,
        "--config", config_file,
        "--steps", "default",
        "--app-name", task_id,
        *[arg for dst in destinations for arg in ("--destination", dst)],
        *(["--date", INTERVAL_START_DAY] if pass_date else [])
    ]

    return SparkOperator(
        task_id=task_id,
        name=task_id.replace("_", "-")[:40],
        zone=zone,
        arguments=args,
        spark_class=QA_TEST_MAIN_CLASS,
        spark_jar=jar,
        spark_failure_msg=QA_TEST_SPARK_FAILURE_MSG,
        spark_config=f"{cluster_type}-etl",
        retries=QA_TEST_RETRIES,
        skip_on_failure=not blocking,
        dag=dag
    )
