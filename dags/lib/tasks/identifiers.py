"""
Tasks of the curated unic identifier ETLs (pathology, medical imaging, external clinic).
"""
from lib.config import CONFIG_FILE, JAR, SPARK_FAILURE_MSG, INTERVAL_START_DATE, INTERVAL_END_DATE, \
    QA_TEST_MAIN_CLASS, QA_TEST_CLUSTER_TYPE, QA_TEST_SPARK_FAILURE_MSG, QA_TEST_RETRIES
from lib.operators.spark import SparkOperator

WINDOW_MAIN_CLASS = "bio.ferlab.ui.etl.red.curated.unic.identifiers.Main"
DAILY_MAIN_CLASS = "bio.ferlab.ui.etl.red.curated.Main"


def identifiers_task(destination: str, steps: str = "default", start_date: str = INTERVAL_START_DATE,
                     end_date: str = INTERVAL_END_DATE, **kwargs) -> SparkOperator:
    """
    Create the identifier ETL task of a destination, run on a window of dates, by default the DAG run's data interval.

    :param destination: Destination of the identifier ETL, e.g. 'curated_unic_identifiers_pathology'.
    :param steps: The ETL steps, 'default' or 'initial'. An initial run rebuilds the whole history, whatever the window.
    :param start_date: Start of the window (excluded), an ISO date time template.
    :param end_date: End of the window (included), an ISO date time template.
    :param kwargs: Other SparkOperator arguments, e.g. skip or trigger_rule.
    :return: SparkOperator task instance of the identifier ETL.
    """
    return SparkOperator(
        task_id=destination,
        name=destination.replace("_", "-")[:40],
        arguments=[
            destination,
            "--config", CONFIG_FILE,
            "--steps", steps,
            "--app-name", destination,
            "--start-date", start_date,
            "--end-date", end_date
        ],
        zone="red",
        spark_class=WINDOW_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=SPARK_FAILURE_MSG,
        spark_config="large-etl",
        **kwargs
    )


def daily_identifiers_task(destination: str, **kwargs) -> SparkOperator:
    """
    Create the identifier ETL task of a destination, run on the date of the DAG run ({{ ds }}).

    :param destination: Destination of the identifier ETL, e.g. 'curated_unic_identifiers_pathology'.
    :param kwargs: Other SparkOperator arguments, e.g. skip.
    :return: SparkOperator task instance of the identifier ETL.
    """
    return SparkOperator(
        task_id=destination,
        name=destination.replace("_", "-")[:40],
        arguments=[
            destination,
            "--config", CONFIG_FILE,
            "--steps", "default",
            "--app-name", destination,
            "--date", "{{ ds }}"
        ],
        zone="red",
        spark_class=DAILY_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=SPARK_FAILURE_MSG,
        spark_config="medium-etl",
        **kwargs
    )


def pending_rows_task(destination: str, **kwargs) -> SparkOperator:
    """
    Create the QA task that fails when the identifier ETL of a destination increased its number of pending
    reports/messages.

    :param destination: Destination of the identifier ETL, e.g. 'curated_unic_identifiers_pathology'.
    :param kwargs: Other SparkOperator arguments, e.g. skip_on_failure.
    :return: SparkOperator task instance of the QA test.
    """
    task_id = f"{destination}_pending_rows"

    return SparkOperator(
        task_id=task_id,
        # Not cut to 40 characters like the ETL tasks: two of them would get the exact pod name of their identifier ETL
        name=task_id.replace("_", "-"),
        arguments=[
            "pending_rows",
            "--config", CONFIG_FILE,
            "--steps", "default",
            "--app-name", task_id,
            "--destination", f"{destination}_pending"
        ],
        zone="red",
        spark_class=QA_TEST_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=QA_TEST_SPARK_FAILURE_MSG,
        spark_config=f"{QA_TEST_CLUSTER_TYPE}-etl",
        retries=QA_TEST_RETRIES,
        **kwargs
    )
