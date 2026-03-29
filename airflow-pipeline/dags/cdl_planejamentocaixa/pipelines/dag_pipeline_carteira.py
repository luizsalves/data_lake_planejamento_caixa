from airflow import DAG
from airflow.version import version
from airflow.operators.dummy_operator import DummyOperator
from datetime import datetime, timedelta
from constructors.pipeline_dag_creator import PipelineDagCreator
from cdl_planejamentocaixa.pipelines.parameters.carteira_cobranca.integration.jobs import *
from cdl_planejamentocaixa.pipelines.parameters.carteira_cobranca.pipeline import pipeline
from cdl_planejamentocaixa.pipelines.parameters.carteira_cobranca.business.jobs import *

# Default settings applied to all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5)
}


# Using a DAG context manager, you don't have to specify the dag property of each task
with DAG('PipelineCarteira',
         start_date=datetime(2021,8,11),
         max_active_runs=3,
         schedule_interval=None,  # https://airflow.apache.org/docs/stable/scheduler.html#dag-runs
         default_args=default_args,
         catchup=False # enable if you don't want historical dag runs to run
         ) as dag:

    t_start = DummyOperator(
        task_id='start'
    )
    
    t_end = DummyOperator(
        task_id='end'
    )
    pdc = PipelineDagCreator(pipeline, dag)
    
    #Integration
    pdc.add_job('Integration', alunsitu_ead, 'Carteira')
    pdc.add_job('Integration', alunsitu_presencial, 'Carteira')


    pipeline_task_group = pdc.create_pipeline_task_group()
    
    t_start >> pipeline_task_group >> t_end