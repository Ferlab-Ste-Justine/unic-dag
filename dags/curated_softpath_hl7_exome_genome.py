"""
DAG continu (quotidien) et d'historique pour extraire les variants des rapports de séquençage d'exome et de génome des messages HL7 de Softpath
"""
# pylint: disable=invalid-name
from datetime import timedelta
from typing import List

from airflow import DAG
from airflow.models import Param

from lib.config import DEFAULT_PARAMS, DEFAULT_ARGS, SPARK_FAILURE_MSG, JAR, CONFIG_FILE, DEFAULT_START_DATE, \
    INTERVAL_START_DAY, INTERVAL_END_DAY
from lib.datasets import curated_softpath_hl7_oru_r01_obx_parsing_reports_delta
from lib.operators.spark import SparkOperator
from lib.slack import Slack
from lib.tasks.notify import end, start

DOC = """
# Curated Softpath HL7 exome genome DAG

DAG continu qui extrait les variants des rapports de séquençage d'exome et de génome (oncologie exclue) parmi les PDF
des messages HL7 de Softpath. Il tourne après chaque run quotidien du DAG `curated_softpath_hl7` : il est déclenché par
le dataset `curated_softpath_hl7_oru_r01_obx_parsing_reports_delta`, publié à la fin de ce run, après son parsing docling.

Le même DAG charge l'historique : le déclencher à la main avec `start_date` et `end_date`.

### Description
1. `curated_softpath_hl7_oru_r01_obx_exome_genome_documents` : une ligne par rapport, avec la version du génome de référence.
2. `curated_softpath_hl7_oru_r01_obx_exome_genome_tables` : les tables extraites par docling de ces rapports.
3. `curated_softpath_hl7_oru_r01_obx_exome_genome_results` : le tableau de variants de chaque rapport, une ligne par variant,
dans les colonnes du gabarit ; un rapport sans tableau de variants garde une ligne vide.

### Journées traitées
- Run quotidien : la journée de `dte_of_message` du run de `curated_softpath_hl7` qui l'a déclenché, donc la même journée
que le parsing docling. Si plusieurs runs l'ont déclenché, de la plus ancienne à la plus récente de leurs journées.
- Run manuel : de `start_date` à `end_date`, les deux incluses, en un seul run. Toujours donner les deux dates. Une date
absente est remplacée par la journée du déclenchement : avec `start_date` seulement, le run va jusqu'à la veille ; sans
dates, ou avec une `end_date` antérieure à cette journée, la plage est vide et le run échoue.

Seules les partitions qui produisent des lignes sont réécrites ; une journée qui n'en produit plus garde ses anciennes
lignes. Un seul run à la fois : les journées qui arrivent pendant un run attendent un run suivant, parfois celui du
lendemain, qui les traite ensemble. Aucune journée n'est perdue, certaines peuvent être chargées avec un jour de retard.
"""

CURATED_ZONE = "red"
CURATED_MAIN_CLASS = "bio.ferlab.ui.etl.red.curated.hl7.exomegenome.Main"

params = DEFAULT_PARAMS.copy()
params.update({
    "start_date": Param(None, type=["null", "string"], format="date",
                        description="First day to load. Manual runs only, always with end_date"),
    "end_date": Param(None, type=["null", "string"], format="date",
                      description="Last day to load, included. Manual runs only, always with start_date")
})

# The run's days [START_DAY, END_DAY): the params of a manual run, else the interval of the triggering runs
START_DAY = f"{{% if params.start_date %}}{{{{ params.start_date }}}}{{% else %}}{INTERVAL_START_DAY}{{% endif %}}"
END_DAY = f"{{% if params.end_date %}}{{{{ macros.ds_add(params.end_date, 1) }}}}{{% else %}}{INTERVAL_END_DAY}{{% endif %}}"

dag = DAG(
    dag_id="curated_softpath_hl7_exome_genome",
    doc_md=DOC,
    start_date=DEFAULT_START_DATE,
    # after each run of curated_softpath_hl7 and its docling parsing
    schedule=[curated_softpath_hl7_oru_r01_obx_parsing_reports_delta],
    params=params,
    dagrun_timeout=timedelta(hours=10),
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
            "--start-date", START_DAY,
            "--end-date", END_DAY
        ]

    exome_tasks_config = [
        ("curated_softpath_hl7_oru_r01_obx_exome_genome_documents", "medium-etl"),
        ("curated_softpath_hl7_oru_r01_obx_exome_genome_tables", "small-etl"),
        ("curated_softpath_hl7_oru_r01_obx_exome_genome_results", "small-etl")
    ]

    exome_tasks = [SparkOperator(
        task_id=task_name,
        name=task_name.replace("_", "-"),
        arguments=get_arguments(task_name),
        zone=CURATED_ZONE,
        spark_class=CURATED_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=SPARK_FAILURE_MSG,
        spark_config=cluster_size,
        dag=dag
    ) for task_name, cluster_size in exome_tasks_config]

    # each task reads what the previous one wrote
    start("start_curated_softpath_hl7_exome_genome") >> exome_tasks[0] >> exome_tasks[1] >> exome_tasks[2] \
        >> end("end_curated_softpath_hl7_exome_genome")
