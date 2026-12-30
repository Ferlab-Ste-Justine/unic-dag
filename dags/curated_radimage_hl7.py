"""
DAG pour le parsing des messages HL7 de Radimage
"""
# pylint: disable=invalid-name
from datetime import datetime, timedelta
from typing import List

from airflow import DAG
from airflow.models import Param

from lib.config import DEFAULT_PARAMS, DEFAULT_ARGS, SPARK_FAILURE_MSG, JAR, CONFIG_FILE, LOCAL_TZ
from lib.groups.parsing.hl7_pdf_docling_parsing import hl7_pdf_docling_parsing
from lib.operators.spark import SparkOperator
from lib.slack import Slack
from lib.tasks.identifiers import daily_identifiers_task
from lib.tasks.notify import start, end

DOC = """
# Curated Radimage HL7 DAG

ETL curated pour parser les messages HL7 radimage déposé en zone rouge

### Description
Cet ETL roule pour parser les messages HL7 et les convertir de messages .hl7 au format Delta. 
Cet ETL roule 1 fois par jour.
Elle parse des données de la date précédante de la date de la run dans airflow, par exemple:
La run du 2 janvier 2020 parse les données du 1 janvier dans le lac.

### Parsing docling
La dernière étape parse avec docling les documents PDF encodés en base64 de la table OBX curated
(`curated_radimage_hl7_oru_r01_obx`) et écrit le rapport markdown, les tables extraites et un
`report.md` par document.

### Identifiants
`curated_unic_identifiers_medical_imaging` ajoute les identifiants des messages de la journée, après les tables pid et obx
curated. Le paramètre `skip_identifiers` (`false` par défaut) permet de l'ignorer.

"""

ANONYMIZED_ZONE = "yellow"
CURATED_ZONE = "red"
CURATED_MAIN_CLASS = "bio.ferlab.ui.etl.red.curated.hl7.Main"

DOCLING_INPUT_SOURCE_ID = "curated_radimage_hl7_oru_r01_obx"
DOCLING_DOC_BATCH_CONCURRENCY = 4
DOCLING_ENABLE_OCR = True
args = DEFAULT_ARGS.copy()
args.update({
    'provide_context': True})

params = DEFAULT_PARAMS.copy()
params.update({'skip_identifiers': Param(True, type="boolean", description="Skip the identifier ETL. Default: True")})

dag = DAG(
    dag_id="curated_radimage_hl7",
    doc_md=DOC,
    start_date=datetime(2013, 10, 5, 1, tzinfo=LOCAL_TZ),
    schedule="0 1 * * *",
    params=params,
    dagrun_timeout=timedelta(hours=2),
    default_args=args,
    is_paused_upon_creation=True,
    catchup=True,
    max_active_runs=1,
    max_active_tasks=3,
    tags=["curated"],
    on_failure_callback=Slack.notify_dag_failure  # Should send notification to Slack when DAG exceeds timeout
)

with dag:
    def get_arguments(destination: str, steps: str = "default") -> List[str]:
        """
        Generate Spark task arguments for the ETL process.
        """
        return [
            "--config", CONFIG_FILE,
            "--steps", steps,
            "--app-name", destination,
            "--destination", destination,
            "--date", "{{ ds }}"
        ]


    radimage_hl7_curated_tasks = [
        ("curated_radimage_hl7_oru_r01_al1", "small-etl"),
        ("curated_radimage_hl7_oru_r01_nte", "small-etl"),
        ("curated_radimage_hl7_oru_r01_obr", "small-etl"),
        ("curated_radimage_hl7_oru_r01_obx", "small-etl"),
        ("curated_radimage_hl7_oru_r01_orc", "small-etl"),
        ("curated_radimage_hl7_oru_r01_pid", "small-etl"),
        ("curated_radimage_hl7_oru_r01_pv1", "small-etl"),
        ("curated_radimage_hl7_oru_r01_zal", "small-etl"),
        ("curated_radimage_hl7_oru_r01_zbr", "small-etl"),
        ("curated_radimage_hl7_oru_r01_zdc", "small-etl"),
        ("curated_radimage_hl7_oru_r01_zrc", "small-etl"),
    ]

    radimage_hl7_curated = [SparkOperator(
        task_id=task_name,
        name=task_name.replace("_", "-"),
        arguments=get_arguments(task_name),
        zone=CURATED_ZONE,
        spark_class=CURATED_MAIN_CLASS,
        spark_jar=JAR,
        spark_failure_msg=SPARK_FAILURE_MSG,
        spark_config=cluster_size,
        dag=dag
    ) for task_name, cluster_size in radimage_hl7_curated_tasks]

    hl7_docling_pipeline = hl7_pdf_docling_parsing(
        input_source_id=DOCLING_INPUT_SOURCE_ID,
        doc_batch_concurrency=DOCLING_DOC_BATCH_CONCURRENCY,
        enable_ocr=DOCLING_ENABLE_OCR,
    )

    start("start_curated_radimage_hl7") >> radimage_hl7_curated >> hl7_docling_pipeline >> end("end_curated_radimage_hl7")

    identifiers = daily_identifiers_task(
        "curated_unic_identifiers_medical_imaging",
        skip="{% if params.skip_identifiers != True %}{% else %}True{% endif %}")
    [dag.get_task("curated_radimage_hl7_oru_r01_pid"), dag.get_task("curated_radimage_hl7_oru_r01_obx")] >> identifiers
