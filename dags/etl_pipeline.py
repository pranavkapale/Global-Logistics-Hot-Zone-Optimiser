from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'logistics_hotzone_pipeline',
    default_args=default_args,
    description='A simple pipeline to ingest and process logistics data',
    schedule_interval=timedelta(days=1),
    start_date=days_ago(1),
    tags=['logistics', 'spark'],
    catchup=False
) as dag:

    ingestion_task = DockerOperator(
        task_id='ingest_data',
        image='logistics-hotzone-spark:3.5.3',
        api_version='auto',
        auto_remove=True,
        command='python /opt/bitnami/spark/work-dir/src/ingestion/ingest.py',
        docker_url='unix://var/run/docker.sock',
        network_mode='global-logistics-hot-zone-optimiser_default',
        mounts=[{
            'Source': '/c/Users/panu/VSCodeProjects/Global-Logistics-Hot-Zone-Optimiser',
            'Target': '/opt/bitnami/spark/work-dir',
            'Type': 'bind'
        }],
        environment={
            'SPARK_MODE': 'worker'
        }
    )

    processing_task = DockerOperator(
        task_id='process_hotzones',
        image='logistics-hotzone-spark:3.5.3',
        api_version='auto',
        auto_remove=True,
        command='python /opt/bitnami/spark/work-dir/src/processing/spatial_join.py',
        docker_url='unix://var/run/docker.sock',
        network_mode='global-logistics-hot-zone-optimiser_default',
        mounts=[{
            'Source': '/c/Users/panu/VSCodeProjects/Global-Logistics-Hot-Zone-Optimiser',
            'Target': '/opt/bitnami/spark/work-dir',
            'Type': 'bind'
        }]
    )

    analysis_task = DockerOperator(
        task_id='generate_heatmap',
        image='logistics-hotzone-spark:3.5.3',
        api_version='auto',
        auto_remove=True,
        command='python /opt/bitnami/spark/work-dir/src/analysis/generate_map.py',
        docker_url='unix://var/run/docker.sock',
        network_mode='global-logistics-hot-zone-optimiser_default',
        mounts=[{
            'Source': '/c/Users/panu/VSCodeProjects/Global-Logistics-Hot-Zone-Optimiser',
            'Target': '/opt/bitnami/spark/work-dir',
            'Type': 'bind'
        }]
    )

    ingestion_task >> processing_task >> analysis_task
