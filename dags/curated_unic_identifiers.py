"""
DAG de backfill des ETLs d'identifiants UNIC
"""
# pylint: disable=invalid-name
from datetime import timedelta
from typing import List

import pendulum
from airflow import DAG
from airflow.models import Param
from airflow.utils.trigger_rule import TriggerRule

from lib.config import DEFAULT_PARAMS, DEFAULT_ARGS, SPARK_FAILURE_MSG, JAR, CONFIG_FILE, \
    LOCAL_TZ
from lib.operators.spark import SparkOperator
from lib.slack import Slack
from lib.tasks.identifiers import identifiers_task, pending_rows_task
from lib.tasks.notify import end, start
from timetables import IntervalTimetable

DOC = """
# Curated UNIC Identifiers DAG

Backfill of the identifier ETLs: each run processes the 13-week window of its data interval, from 1999-12-03 to
2026-12-04.

### Tasks
1. `curated_unic_identifiers_common_names` and `curated_unic_identifiers_street_names`: the replacement names, rebuilt
   from every version of eclinibase. Skipped when `skip_names` is true.
2. The identifier ETLs, in parallel. The reports/messages that cannot be linked to a unicId go to its `_pending`
   table.
   * `curated_unic_identifiers_pathology`: the softpath HL7 messages of the window. Skipped when `skip_pathology` is
     true.
   * `curated_unic_identifiers_medical_imaging`: the radimage HL7 messages of the window. Skipped when
     `skip_medical_imaging` is true.
   * `curated_unic_identifiers_external_clinic`: the cscmed report sections ingested in the window. Skipped when
     `skip_external_clinic` is true.
3. `<identifier ETL>_pending_rows`: fails (shown as skipped) when its identifier ETL increased its number of pending
   reports/messages. Skipped with its identifier ETL.

### Triggering
The names tables must exist before the backfill starts.
* `skip_names` parameter: `true` to skip the common names and street names ETLs. Defaults to `true`.
* `skip_pathology`, `skip_medical_imaging` and `skip_external_clinic` parameters: `true` to skip the identifier ETL.
  Default to `false`.
* `skip_doctors` parameter: `true` to skip the doctors ETL. Defaults to `true`.
* `skip_schools` parameter: `true` to skip the schools ETL. Defaults to `true`.
* `run_type` parameter: `default` or `initial`, the steps of the identifier ETLs. Defaults to `default`. The names,
  doctors and schools ETLs always run in `default`: they rebuild their whole table on every run.

### Reset
An identifier ETL run in `initial` deletes its tables (main and pending), then rebuilds them from the whole history,
whatever the window of the run. To rebuild the identifier tables:
1. Unpause, and trigger a manual run with `run_type` set to `initial`, and `skip_names`, `skip_doctors` and
   `skip_schools` set to `false`. The names ETLs run before the identifier ETLs. Wait for its success, then pause.
2. Do not delete the DAG runs: with `catchup`, every window would run again.

The `_pending_rows` tasks of that run fail (shown as skipped) when a rebuilt pending table is not empty: it is compared
with no table.
"""

CURATED_ZONE = "red"
CURATED_MAIN_CLASS = "bio.ferlab.ui.etl.red.curated.Main"

NAMES_DESTINATIONS = ["curated_unic_identifiers_common_names", "curated_unic_identifiers_street_names"]
DOCTORS_DESTINATION = "curated_unic_identifiers_doctors"
SCHOOLS_DESTINATION = "curated_unic_identifiers_schools"
IDENTIFIERS_DESTINATIONS = {
    "curated_unic_identifiers_pathology": "skip_pathology",
    "curated_unic_identifiers_medical_imaging": "skip_medical_imaging",
    "curated_unic_identifiers_external_clinic": "skip_external_clinic",
}

BACKFILL_WEEKS = 13
# Covers the first date of the HL7 messages, 1999-12-03 (the start_date of curated_softpath_hl7).
BACKFILL_START_DATE = pendulum.datetime(1999, 10, 8, 1, tz=LOCAL_TZ)

BACKFILL_END_DATE = pendulum.datetime(2026, 9, 4, 1, tz=LOCAL_TZ)

params = DEFAULT_PARAMS.copy()
params.update({'skip_names': Param(True, type="boolean",
                                   description="Skip the common names and street names ETLs. Default: True"),
               'skip_pathology': Param(False, type="boolean", description="Skip the pathology ETL. Default: False"),
               'skip_medical_imaging': Param(False, type="boolean",
                                             description="Skip the medical imaging ETL. Default: False"),
               'skip_external_clinic': Param(False, type="boolean",
                                             description="Skip the external clinic ETL. Default: False"),
               'skip_doctors': Param(True, type="boolean", description="Skip the doctors ETL. Default: True"),
               'skip_schools': Param(True, type="boolean", description="Skip the schools ETL. Default: True"),
               'run_type': Param('default', enum=['default', 'initial'],
                                 description="Steps of the identifier ETLs. Default: default")})

dag = DAG(
    dag_id="curated_unic_identifiers",
    doc_md=DOC,
    start_date=BACKFILL_START_DATE,
    end_date=BACKFILL_END_DATE,
    schedule=IntervalTimetable(interval=timedelta(weeks=BACKFILL_WEEKS)),
    params=params,
    dagrun_timeout=timedelta(hours=20),  # An initial run rebuilds the whole history
    default_args=DEFAULT_ARGS,
    is_paused_upon_creation=True,
    catchup=True,
    max_active_runs=1,  # The identifier ETLs merge into their stored rows, window after window
    render_template_as_native_obj=True,  # The skip_* params are rendered as booleans
    tags=["curated", "backfill"],
    on_failure_callback=Slack.notify_dag_failure
)

with dag:
    def get_arguments(destination: str) -> List[str]:
        """
        Generate Spark task arguments for the ETL process.
        """
        return [
            destination,
            "--config", CONFIG_FILE,
            "--steps", "default",
            "--app-name", destination
        ]

    names = [SparkOperator(
        task_id=destination,
        name=destination.replace("_", "-")[:40],
        arguments=get_arguments(destination),
        zone=CURATED_ZONE,
        spark_class=CURATED_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=SPARK_FAILURE_MSG,
        spark_config="medium-etl",
        skip="{{ params.skip_names }}",
        dag=dag
    ) for destination in NAMES_DESTINATIONS]

    doctors = SparkOperator(
        task_id=DOCTORS_DESTINATION,
        name=DOCTORS_DESTINATION.replace("_", "-")[:40],
        arguments=get_arguments(DOCTORS_DESTINATION),
        zone=CURATED_ZONE,
        spark_class=CURATED_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=SPARK_FAILURE_MSG,
        spark_config="medium-etl",
        skip="{{ params.skip_doctors }}",
        dag=dag
    )

    schools = SparkOperator(
        task_id=SCHOOLS_DESTINATION,
        name=SCHOOLS_DESTINATION.replace("_", "-")[:40],
        arguments=get_arguments(SCHOOLS_DESTINATION),
        zone=CURATED_ZONE,
        spark_class=CURATED_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=SPARK_FAILURE_MSG,
        spark_config="small-etl",
        skip="{{ params.skip_schools }}",
        dag=dag
    )

    start_task = start("start_curated_unic_identifiers")
    end_task = end("end_curated_unic_identifiers")

    for identifiers_destination, skip_param in IDENTIFIERS_DESTINATIONS.items():
        identifiers = identifiers_task(
            identifiers_destination,
            steps="{{ params.run_type }}",
            skip=f"{{{{ params.{skip_param} }}}}",
            trigger_rule=TriggerRule.NONE_FAILED  # Runs when the names tasks are skipped
        )
        pending_rows = pending_rows_task(identifiers_destination, skip_on_failure=True)

        names >> identifiers >> pending_rows >> end_task

    start_task >> names
    start_task >> doctors >> end_task
    start_task >> schools >> end_task
