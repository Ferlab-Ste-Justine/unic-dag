"""
Dataset coupling between curated_unic (producer) and warehouse_unic (consumer), and between curated_softpath_hl7
(producer) and curated_softpath_hl7_cgh_onco and curated_softpath_hl7_exome_genome (consumers).
"""
from lib.datasets import anonymized_unic_patient_index, curated_softpath_hl7_oru_r01_obx_parsing_reports_delta


def test_curated_unic_publishes_patient_index_dataset(dag_bag):
    dag = dag_bag.dags["curated_unic"]
    outlets = [uri for task in dag.tasks for uri in (d.uri for d in task.outlets)]
    assert anonymized_unic_patient_index.uri in outlets


def test_warehouse_unic_scheduled_on_patient_index_dataset(dag_bag):
    dag = dag_bag.dags["warehouse_unic"]
    condition = dag.timetable.dataset_condition
    uris = [d.uri for _, d in condition.iter_datasets()]
    assert uris == [anonymized_unic_patient_index.uri]


def test_curated_softpath_hl7_publishes_docling_reports_dataset(dag_bag):
    dag = dag_bag.dags["curated_softpath_hl7"]
    outlets = [uri for task in dag.tasks for uri in (d.uri for d in task.outlets)]
    assert curated_softpath_hl7_oru_r01_obx_parsing_reports_delta.uri in outlets


def test_curated_softpath_hl7_cgh_onco_scheduled_on_docling_reports_dataset(dag_bag):
    dag = dag_bag.dags["curated_softpath_hl7_cgh_onco"]
    condition = dag.timetable.dataset_condition
    uris = [d.uri for _, d in condition.iter_datasets()]
    assert uris == [curated_softpath_hl7_oru_r01_obx_parsing_reports_delta.uri]


def test_curated_softpath_hl7_exome_genome_scheduled_on_docling_reports_dataset(dag_bag):
    dag = dag_bag.dags["curated_softpath_hl7_exome_genome"]
    condition = dag.timetable.dataset_condition
    uris = [d.uri for _, d in condition.iter_datasets()]
    assert uris == [curated_softpath_hl7_oru_r01_obx_parsing_reports_delta.uri]
