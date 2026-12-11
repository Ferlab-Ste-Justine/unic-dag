"""
DAG quotidien pour extraire les résultats des rapports de CGH oncologique des messages HL7 de Softpath
"""
# pylint: disable=invalid-name
from datetime import timedelta
from typing import List

from airflow import DAG

from lib.groups.qa import tests as qa_group
from lib.config import DEFAULT_PARAMS, DEFAULT_ARGS, SPARK_FAILURE_MSG, JAR, CONFIG_FILE, DEFAULT_START_DATE, \
    INTERVAL_START_DAY
from lib.datasets import curated_softpath_hl7_oru_r01_obx_parsing_reports_delta
from lib.operators.spark import SparkOperator
from lib.slack import Slack
from lib.tasks.notify import end, start

DOC = """
# Curated Softpath HL7 CGH onco DAG

DAG quotidien qui extrait les résultats des rapports de CGH sur micropuce oncologique parmi les PDF des messages HL7 de
Softpath. Il est déclenché par le dataset `curated_softpath_hl7_oru_r01_obx_parsing_reports_delta`, publié à la fin de
chaque run du DAG `curated_softpath_hl7`, après son parsing docling.

L'historique jusqu'au 2026-11-27 a été chargé par le DAG `curated_softpath_hl7_cgh_onco_backfill`.

### Description
1. `curated_softpath_hl7_oru_r01_obx_cgh_onco_documents` : une ligne par rapport de CGH oncologique avec le spécimen extrait du rapport.
2. `curated_softpath_hl7_oru_r01_obx_cgh_onco_tables` : les tables extraites par docling de ces rapports.
3. `curated_softpath_hl7_oru_r01_obx_cgh_onco_results` : le tableau de résultats de chaque rapport, une ligne par ligne du
tableau, dans les colonnes du gabarit.
4. Tests QA (groupe `post_tests`) ; un test en échec fait échouer le run :
   - `curated_softpath_hl7_missing_docling_reports` : chaque document de `curated_softpath_hl7_oru_r01_obx` de la journée
   du run a son rapport docling ;
   - `curated_softpath_hl7_cgh_onco_no_gabarit_header` : la part des rapports sans en-tête du gabarit, sur les 365 jours
   jusqu'à la journée du run, reste sous le seuil ;
   - `curated_softpath_hl7_cgh_onco_lines_off_gabarit` : la part des lignes hors gabarit (sans anomalie, sans résultat,
   ou une signification clinique qui n'est pas un niveau), sur les 365 jours jusqu'à la journée du run, reste sous le seuil.

Les deux tests de CGH couvrent 365 jours car les rapports sont peu nombreux (environ 100 en 365 jours en 2026) : une
journée ou un mois n'en contient pas assez pour que la part ait un sens.

### Journée
Chaque run traite une journée de `dte_of_message` (`--date`) : le `data_interval_start` du run de `curated_softpath_hl7`
qui l'a déclenché, donc la même journée que le parsing docling.
"""

CURATED_ZONE = "red"
CURATED_MAIN_CLASS = "bio.ferlab.ui.etl.red.curated.hl7.cghonco.Main"

dag = DAG(
    dag_id="curated_softpath_hl7_cgh_onco",
    doc_md=DOC,
    start_date=DEFAULT_START_DATE,
    # after each run of curated_softpath_hl7 and its docling parsing
    schedule=[curated_softpath_hl7_oru_r01_obx_parsing_reports_delta],
    params=DEFAULT_PARAMS,
    dagrun_timeout=timedelta(hours=4),
    default_args=DEFAULT_ARGS,
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    tags=["curated", "hl7"],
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
            "--date", INTERVAL_START_DAY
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
        dag=dag
    ) for task_name, cluster_size in cgh_tasks_config]

    post_tests = [
        {"name": "missing_docling_reports", "destinations": ["curated_softpath_hl7_oru_r01_obx_parsing_reports_delta"],
         "cluster_type": "small", "pass_date": True},
        {"name": "cgh_onco_no_gabarit_header", "destinations": ["curated_softpath_hl7_oru_r01_obx_cgh_onco_tables"],
         "cluster_type": "xsmall", "pass_date": True},
        {"name": "cgh_onco_lines_off_gabarit", "destinations": ["curated_softpath_hl7_oru_r01_obx_cgh_onco_results"],
         "cluster_type": "xsmall", "pass_date": True}
    ]

    qa_tests = qa_group.tests.override(group_id="post_tests")(
        post_tests, "softpath_hl7", CURATED_ZONE, "curated", CONFIG_FILE, JAR, dag)

    # each task reads what the previous one wrote
    start("start_curated_softpath_hl7_cgh_onco") >> cgh_tasks[0] >> cgh_tasks[1] >> cgh_tasks[2] \
        >> end("end_curated_softpath_hl7_cgh_onco") >> qa_tests
