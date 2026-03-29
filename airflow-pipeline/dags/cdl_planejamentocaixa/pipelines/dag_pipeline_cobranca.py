from airflow import DAG
from airflow.version import version
from airflow.operators.dummy_operator import DummyOperator
from datetime import datetime, timedelta
from constructors.pipeline_dag_creator import PipelineDagCreator
from cdl_planejamentocaixa.pipelines.parameters.cobranca_diaria.integration.jobs import *
from cdl_planejamentocaixa.pipelines.parameters.cobranca_diaria.pipeline import pipeline
from cdl_planejamentocaixa.pipelines.parameters.cobranca_diaria.business.jobs import *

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
with DAG('PipelineCobranca',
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
    pdc.add_job('Integration', bi_carteira_cobranca, 'Cobranca')
    pdc.add_job('Integration', bi_isencao_credito_maior_debito, 'Cobranca')
    pdc.add_job('Integration', bi_isencao_matricula_nao_paga, 'Cobranca')
    pdc.add_job('Integration', bi_pep, 'Cobranca')
    pdc.add_job('Integration', bi_pma, 'Cobranca')
    pdc.add_job('Integration', bi_negativados, 'Cobranca')
    pdc.add_job('Integration', base_zeus, 'Cobranca')
    pdc.add_job('Integration', isencao_raid, 'Cobranca')

    #Business
    pdc.add_job('Business', cd_carteira, 'Cobranca')
    
    #Analítico
    pdc.add_job('Business', analitic_cd_carteira, 'analitic')
    
    pdc.add_job('Business', analitic_cd_carteira_00001, 'analitic')
    
    pdc.add_job('Business', analitic_cd_carteira_00002, 'analitic')

    pipeline_task_group = pdc.create_pipeline_task_group()
    
    t_start >> pipeline_task_group >> t_end