"""Unit tests for lib.tasks.publish."""
from lib.tasks.publish import get_publish_kwargs, trigger_publish_dag


# each table is read from the bucket it was released in, with the connection of that bucket
def test_get_publish_kwargs_reads_each_table_from_its_input_bucket():
    config = {
        "input_buckets": ["green-prd", "red-prd"],
        "clinical_bucket": "published-clinical-myproj",
        "nominative_bucket": None,
        "sources": {
            "published_myproj_table_a": {"input_bucket": "green-prd", "output_bucket": "published-clinical-myproj",
                                         "output_path": "/2026-12-28/myproj_table_a_2026_12_28", "table": "table_a"},
            "published_myproj_table_b": {"input_bucket": "red-prd", "output_bucket": "published-clinical-myproj",
                                         "output_path": "/2026-12-28/myproj_table_b_2026_12_28", "table": "table_b"},
        },
    }

    kwargs = get_publish_kwargs.function(resource_code="myproj", version_to_publish="2026-12-28",
                                         minio_conn_id="yellow_minio", config=config)

    assert kwargs == [
        {"parquet_bucket_name": "green-prd", "parquet_dir_key": "released/myproj/2026-12-28/table_a",
         "excel_bucket_name": "published-clinical-myproj",
         "excel_output_key": "/2026-12-28/myproj_table_a_2026_12_28.xlsx", "minio_conn_id": "green_minio"},
        {"parquet_bucket_name": "red-prd", "parquet_dir_key": "released/myproj/2026-12-28/table_b",
         "excel_bucket_name": "published-clinical-myproj",
         "excel_output_key": "/2026-12-28/myproj_table_b_2026_12_28.xlsx", "minio_conn_id": "red_minio"},
    ]


def test_trigger_publish_dag_passes_the_input_buckets():
    operator = trigger_publish_dag(resource_code="myproj", version_to_publish="2026-12-28",
                                   input_buckets=["green-prd"])
    assert operator.conf["input_buckets"] == ["green-prd"]


def test_trigger_publish_dag_passes_no_input_buckets_by_default():
    operator = trigger_publish_dag(resource_code="myproj", version_to_publish="2026-12-28")
    assert operator.conf["input_buckets"] is None
