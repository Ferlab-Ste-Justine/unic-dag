# pylint: disable=import-outside-toplevel, redefined-outer-name, reimported, too-many-locals
import logging
import os
import re
from contextlib import closing
from datetime import datetime

import pandas as pd
import psycopg2
from airflow.decorators import task
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.models import DagRun
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from lib.config import PUBLISHED_BUCKET, YELLOW_MINIO_CONN_ID, DEFAULT_VERSION
from lib.postgres import get_pg_ca_hook, PostgresEnv, unic_postgres_vlan2_ca_cert
from lib.publish_utils import FileType, add_extension_to_path, determine_minio_conn_id_from_config
from sql.publish import (update_dict_current_version_query, get_publish_dictionary_query, resource_query,
                         dict_table_query, variable_query, value_set_query, value_set_code_query, mapping_query)


@task
def get_resource_code(ti=None) -> str:
    dag_run: DagRun = ti.dag_run
    resource_code = dag_run.conf['resource_code']

    if not resource_code:
        raise AirflowFailException("DAG param 'resource_code' is required.")
    return resource_code


@task
def get_version_to_publish(ti=None) -> str:
    dag_run: DagRun = ti.dag_run
    version_to_publish = dag_run.conf['version_to_publish']
    date_format = "%Y-%m-%d"
    if not version_to_publish:
        raise AirflowFailException("DAG param 'version_to_publish' is required. Expected format: YYYY-MM-DD")

    if version_to_publish == DEFAULT_VERSION:
        return version_to_publish

    try:
        datetime.strptime(version_to_publish, date_format)
    except ValueError as error:
        raise AirflowFailException(
            "DAG param 'version_to_publish' is not in the correct format. Expected format: YYYY-MM-DD") from error

    return version_to_publish


@task
def get_include_dictionary(ti=None) -> bool:
    dag_run: DagRun = ti.dag_run
    return dag_run.conf['include_dictionary']


@task
def get_skip_index(ti=None) -> bool:
    dag_run: DagRun = ti.dag_run
    return dag_run.conf['skip_index']


@task
def get_input_bucket(ti=None) -> str:
    dag_run: DagRun = ti.dag_run
    return dag_run.conf.get('input_bucket') or None


@task
def get_release_id(ti=None) -> str:
    dag_run: DagRun = ti.dag_run
    release_id = dag_run.conf['release_id']
    regex = r"^re_\d{4}$"
    if not release_id:
        return release_id
    if re.fullmatch(regex, release_id):
        return dag_run.conf['release_id']
    raise AirflowFailException(
        "DAG param 'release_id' is not in the correct format. Expected format: re_xxxx where x is a digit.")

@task.virtualenv(requirements=["pyhocon==0.3.61"], system_site_packages=True)
def extract_config_info_to_publish(
        resource_code: str,
        version_to_publish: str,
        minio_conn_id: str = None,
        input_bucket: str = None
) -> dict:
    """
   This function retrieves the necessary table names, S3 paths WITHOUT their extension,
    and bucket IDs for publishing data. The logic for the retrieval is contained inside
    ``DatalakeConfig.extract_publish_config_info``; see that method for the structure of the returned dictionary:
    {
        "sources": {"<source_id>": {"output_bucket": ..., "output_path": ..., "table": ...}, ...},
        "clinical_bucket": str | None,
        "nominative_bucket": str | None,
        "input_bucket": <bucket_name>,
    }

    :param resource_code: Resource code of the project to publish.
    :param version_to_publish: Version of the project to publish.
    :param minio_conn_id: Fallback Minio connection id, used for the buckets which cannot map to a zone.
    :param input_bucket: Released bucket to read from. Defaults to the bucket of the project's released sources.
    :returns : Dictionary containing the source IDs, input & output buckets, output paths, and table names.
    """
    from lib.datalake_config import DatalakeConfig

    # The publish task group passes YELLOW_MINIO_CONN_ID explicitly.
    config = DatalakeConfig(minio_conn_id=minio_conn_id)
    return config.extract_publish_config_info(resource_code=resource_code,
                                              version_to_publish=version_to_publish,
                                              input_bucket=input_bucket)


def get_dictionary_output_bucket_name(clinical_bucket: str,
                                      nominative_bucket: str) -> str:
    """
    Get the output bucket name for the dictionary based on the outputs of the mini-config.

    :param clinical_bucket: The clinical bucket name, if it exists.
    :param nominative_bucket: The nominative bucket name, if it exists.
    :return: The output bucket name for the dictionary.
    """
    if clinical_bucket is not None:
        return clinical_bucket
    if nominative_bucket is not None:
        return nominative_bucket
    return PUBLISHED_BUCKET


@task(task_id="publish_dictionary")
def publish_dictionary(
        resource_code: str,
        version_to_publish: str,
        include_dictionary: bool,
        pg_conn_id: str,
        config: dict,
        minio_conn_id: str = YELLOW_MINIO_CONN_ID) -> None:
    """
    Publish research project dictionary.

    :param resource_code: resource code of project to publish.
    :param version_to_publish: version of project to publish.
    :param include_dictionary: Specify if the dictionary should be included.
    :param pg_conn_id: Postgres connection id.
    :param config: Relevant info of this resource_code extracted from the hocon config and input minio path.
    :param s3_destination_bucket: S3 bucket where the dictionary will be published.
    :param minio_conn_id: Minio connection id.
    :return: None
    """

    if not include_dictionary:
        raise AirflowSkipException()

    s3_destination_bucket = get_dictionary_output_bucket_name(
        clinical_bucket=config["clinical_bucket"],
        nominative_bucket=config["nominative_bucket"]
    )

    # define connection vars
    # The same hook reads the resource's released data and uploads the dictionary to the destination
    # bucket, so both buckets have to be weighed when picking the connection.
    s3 = S3Hook(aws_conn_id=determine_minio_conn_id_from_config(minio_conn_id,
                                                                config.get("input_bucket"),
                                                                output_bucket=s3_destination_bucket))
    ca_cert = unic_postgres_vlan2_ca_cert(PostgresEnv.PROD)
    pg = get_pg_ca_hook(pg_conn_id, ca_cert)

    with closing(pg.get_conn()) as conn:
        result_map = {
            "Resource": pd.read_sql(resource_query(resource_code), conn),
            "Dict Tables": pd.read_sql(dict_table_query(resource_code), conn),
            "Variable": pd.read_sql(variable_query(resource_code), conn),
            "Value Sets": pd.read_sql(value_set_query(resource_code), conn),
            "Value Set Codes": pd.read_sql(value_set_code_query(resource_code), conn),
            "Mappings": pd.read_sql(mapping_query(resource_code), conn)
        }

    # set up local Excel file
    local_excel_directory = '/tmp/excel/'
    os.makedirs(local_excel_directory, exist_ok=True)
    local_excel_file = f"{os.path.join(local_excel_directory, os.path.basename(resource_code))}.xlsx"

    # convert to excel
    try:
        with pd.ExcelWriter(local_excel_file) as excel_writer:  # pylint: disable=abstract-class-instantiated
            for sheet, data in result_map.items():
                data.to_excel(excel_writer, sheet_name=sheet, index=False)
    except Exception as e:
        logging.error('Failed to convert %s to excel: %s', local_excel_file, e)
        raise AirflowFailException() from e

    # Upload to minio
    try:
        key = f"{version_to_publish}/{resource_code}_dictionary_{version_to_publish.replace('-', '_')}.xlsx"
        s3.load_file(local_excel_file, key=key, bucket_name=s3_destination_bucket, replace=True)
    except Exception as e:
        logging.error('Failed to upload Excel file %s to minio: %s', local_excel_file, e)
        raise AirflowFailException() from e


@task(task_id='update_dict_current_version')
def update_dict_current_version(dict_version: str, resource_code: str, include_dictionary: bool,
                                pg_conn_id: str) -> None:
    """
    Update dict version for a given resource.

    :param dict_version: New dict version to set.
    :param resource_code: Resource code associated to the dict.
    :param include_dictionary: Specify if the dictionary should be included.
    :param pg_conn_id: Postgres connection id.
    :return: None
    """
    if not include_dictionary:
        raise AirflowSkipException()

    ca_cert = unic_postgres_vlan2_ca_cert(PostgresEnv.PROD)
    pg_conn = get_pg_ca_hook(pg_conn_id, ca_cert).get_conn()

    with pg_conn.cursor() as cur:
        try:
            cur.execute(update_dict_current_version_query(resource_code, dict_version))
            pg_conn.commit()
        except psycopg2.DatabaseError as e:
            pg_conn.rollback()
            logging.error('Failed to update dict version for %s: %s', resource_code, e)
            raise AirflowFailException() from e


@task
def get_publish_kwargs(resource_code: str, version_to_publish: str, minio_conn_id: str, config: dict) -> list:
    """
    Get kwargs for publishing data to Excel.

    :param resource_code: Resource code of the project to publish.
    :param version_to_publish: Version of the project to publish.
    :param minio_conn_id: Minio connection id, defaults to YELLOW_MINIO_CONN_ID.
    :param config: Parsed HOCON configuration.
    :return: List of kwargs for publishing data.
    """

    # Set default constants if not provided
    if minio_conn_id is None:
        minio_conn_id = YELLOW_MINIO_CONN_ID

    list_of_kwargs = []
    for source_info in config["sources"].values():
        table = source_info["table"]

        # Choose the appropriate conn id depending on the config
        chosen_conn_id = determine_minio_conn_id_from_config(minio_conn_id,
                                                             config.get("input_bucket"),
                                                             output_bucket=source_info.get("output_bucket"))

        list_of_kwargs.append({
            "parquet_bucket_name": config["input_bucket"],
            "parquet_dir_key": f'released/{resource_code}/{version_to_publish}/{table}',
            "excel_bucket_name": source_info["output_bucket"],
            "excel_output_key": add_extension_to_path(source_info["output_path"], FileType.EXCEL),
            "minio_conn_id": chosen_conn_id,
        })

    return list_of_kwargs


def trigger_publish_dag(
        resource_code: str,
        version_to_publish: str,
        include_dictionary: bool = True,
        skip_index: bool = True,
        release_id: str = "",
        env: PostgresEnv = PostgresEnv.PROD,
        input_bucket: str = None) -> TriggerDagRunOperator:
    """
    Trigger the publish DAG with the given parameters.

    :param resource_code: Resource code of the project to publish.
    :param version_to_publish: Version of the project to publish.
    :param include_dictionary: Specify if the dictionary should be included, True by default.
    :param skip_index: Boolean that sets whether the OpenSearch indexing is skipped, True by default.
    :param release_id: Release id of OpenSearch index.
    :param env: Postgres environment to use for the DAG, default of "prod"
    :param input_bucket: Released bucket to read from. Defaults to the bucket of the project's released sources.
        Also suffixes the task id, so one DAG can publish the same project from two buckets.
    :return: TriggerDagRunOperator
    """
    return TriggerDagRunOperator(
        task_id=f"trigger_publish_{resource_code}" + (f"_{input_bucket}" if input_bucket else ""),
        trigger_dag_id=f"unic_publish_project_{env.value}",
        conf={
            "resource_code": resource_code,
            "version_to_publish": version_to_publish,
            "include_dictionary": include_dictionary,
            "skip_index": skip_index,
            "release_id": release_id,
            "input_bucket": input_bucket
        },
        wait_for_completion=True,  # Wait for the triggered DAG to complete before continuing
        poke_interval=60,  # Check the status of the triggered DAG every 60 seconds.
        # The default failed_states is None, thus provide "failed" as a failed state to check against.
        failed_states=["failed"],
        retries=3,  # Number of retries if the trigger fails
    )


def get_publish_dictionary(resource_code: str, pg_conn_id: str) -> bool:
    """
    Get value of the publish_dictionary column for given resource code.

    :param resource_code: Resource code associated to the dict.
    :param pg_conn_id: Postgres connection id.
    :return: Boolean indicating if the dictionary is to be published.
    """
    ca_cert = unic_postgres_vlan2_ca_cert(PostgresEnv.PROD)  # We always publish to PROD
    pg_conn = get_pg_ca_hook(pg_conn_id, ca_cert).get_conn()

    with pg_conn.cursor() as cur:
        try:
            cur.execute(get_publish_dictionary_query(resource_code))
            return cur.fetchone()[0]
        except Exception as e:
            logging.error('Failed to retrieve publish for %s: %s', resource_code, e)
            raise AirflowFailException() from e


@task.short_circuit
def validate_publish_dictionary(resource_code: str, pg_conn_id, include_dictionary: bool, skip: bool = False) -> bool:
    """
    Validate if the dictionary is to be published in the portal.

    :param resource_code: Resource code associated to the dict.
    :param pg_conn_id: Postgres connection id.
    :param include_dictionary: Specify if the dictionary should be included. If False, skips the task.
    :param skip: If True, skips the task. False by default.
    :return: ShortCircuitOperator.
    """

    if skip or not include_dictionary:
        raise AirflowSkipException()

    return get_publish_dictionary(resource_code=resource_code, pg_conn_id=pg_conn_id)
