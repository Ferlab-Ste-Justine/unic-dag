"""
DAG d'historique pour extraire les résultats des rapports de CGH oncologique des messages HL7 de Softpath
"""
# pylint: disable=invalid-name
from datetime import timedelta
from typing import List

import pendulum
from airflow import DAG

from lib.config import DEFAULT_PARAMS, DEFAULT_ARGS, SPARK_FAILURE_MSG, JAR, CONFIG_FILE, LOCAL_TZ
from lib.operators.spark import SparkOperator
from lib.slack import Slack
from lib.tasks.notify import end, start
from timetables import IntervalTimetable

DOC = """
# Curated Softpath HL7 CGH onco backfill DAG

DAG d'historique qui extrait les résultats des rapports de CGH sur micropuce oncologique parmi les PDF des messages HL7
de Softpath, par fenêtres de 13 semaines de `dte_of_message`.

L'historique a été chargé jusqu'au 2026-11-27 ; le DAG quotidien `curated_softpath_hl7_cgh_onco` prend la suite. Ce DAG
ne roule plus de lui-même (`start_date` = `end_date`) : pour recharger une fenêtre, mettre `start_date` et `end_date` au
début de la fenêtre.

### Description
1. `curated_softpath_hl7_oru_r01_obx_cgh_onco_documents` : une ligne par rapport de CGH oncologique avec le spécimen extrait du rapport.
2. `curated_softpath_hl7_oru_r01_obx_cgh_onco_tables` : les tables extraites par docling de ces rapports, lues depuis
l'arborescence CSV de `curated_softpath_hl7_oru_r01_obx_parsing_tables`.
3. `curated_softpath_hl7_oru_r01_obx_cgh_onco_results` : le tableau de résultats de chaque rapport, une ligne par ligne du
tableau, dans les colonnes `anomaly`, `result`, `cnv_cnloh`, `clinical_significance`, `specimen` et `genome_version`.

### Taille des clusters
`medium-etl` pour la première tâche, qui lit tous les segments HL7 de la fenêtre ; `small-etl` pour les deux autres, qui
ne lisent que les rapports de CGH oncologique (moins de 5000 rapports sur tout l'historique).

### Fenêtre
Chaque run traite sa propre fenêtre `[data_interval_start, data_interval_end)` de `dte_of_message`. Seules les partitions
de la fenêtre qui produisent des lignes sont réécrites ; une journée qui n'en produit plus garde ses anciennes lignes.

### Runs en parallèle
Jusqu'à 3 fenêtres en cours en même temps, en pipeline. Chaque tâche ne tourne qu'une fois à la fois, toutes fenêtres
confondues (`max_active_tis_per_dag=1`) : chaque table n'a qu'une tâche qui l'écrit à la fois. Les tâches d'une même
fenêtre restent dans l'ordre.
"""

CURATED_ZONE = "red"
CURATED_MAIN_CLASS = "bio.ferlab.ui.etl.red.curated.hl7.cghonco.Main"

dag = DAG(
    dag_id="curated_softpath_hl7_cgh_onco_backfill",
    doc_md=DOC,
    # Set start_date and end_date to same day: the history is loaded, the DAG only runs the window starting at that date.
    start_date=pendulum.datetime(1999, 1, 1, 0, tz=LOCAL_TZ),
    end_date=pendulum.datetime(1999, 1, 1, 0, tz=LOCAL_TZ),
    schedule=IntervalTimetable(interval=timedelta(weeks=13)),  # ~3 months
    params=DEFAULT_PARAMS,
    dagrun_timeout=timedelta(hours=10),
    default_args=DEFAULT_ARGS,
    is_paused_upon_creation=True,
    catchup=True,
    max_active_runs=3,
    tags=["curated", "hl7", "backfill"],
    on_failure_callback=Slack.notify_dag_failure  # Should send notification to Slack when DAG exceeds timeout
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
            "--app-name", destination,
            "--start-date", "{{ data_interval_start.in_timezone('America/Montreal').format('YYYY-MM-DD') }}",
            "--end-date", "{{ data_interval_end.in_timezone('America/Montreal').format('YYYY-MM-DD') }}"
        ]

    cgh_tasks_config = [
        ("curated_softpath_hl7_oru_r01_obx_cgh_onco_documents", "medium-etl"),
        ("curated_softpath_hl7_oru_r01_obx_cgh_onco_tables", "small-etl"),
        ("curated_softpath_hl7_oru_r01_obx_cgh_onco_results", "small-etl")
    ]

    cgh_tasks = [SparkOperator(
        task_id=task_name,
        name=task_name.replace("_", "-"),
        arguments=get_arguments(task_name),
        zone=CURATED_ZONE,
        spark_class=CURATED_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=SPARK_FAILURE_MSG,
        spark_config=cluster_size,
        max_active_tis_per_dag=1,
        dag=dag
    ) for task_name, cluster_size in cgh_tasks_config]

    # each task reads what the previous one wrote
    start("start_curated_softpath_hl7_cgh_onco_backfill") >> cgh_tasks[0] >> cgh_tasks[1] >> cgh_tasks[2] >> end("end_curated_softpath_hl7_cgh_onco_backfill")
