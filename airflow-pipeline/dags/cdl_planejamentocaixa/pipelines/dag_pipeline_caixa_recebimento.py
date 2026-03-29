from airflow import DAG
from airflow.version import version
from airflow.operators.dummy_operator import DummyOperator
from datetime import datetime, timedelta
from constructors.pipeline_dag_creator import PipelineDagCreator
from cdl_planejamentocaixa.pipelines.parameters.caixa_recebimento.pipeline import pipeline
from cdl_planejamentocaixa.pipelines.parameters.caixa_recebimento.integration.jobs import *
from cdl_planejamentocaixa.pipelines.parameters.caixa_recebimento.integration.external_job import *
from cdl_planejamentocaixa.pipelines.parameters.caixa_recebimento.business.jobs import *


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
with DAG('PipelineCaixaRecebimentos',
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
    #pdc.add_job('Integration', bi_contrato, 'Recebimento')
    #pdc.add_job('Integration', bi_carteira_cobranca, 'Recebimento')
    #pdc.add_job('Integration', bi_originais, 'Recebimento')
    #pdc.add_job('Integration', bi_acordos_promessas, 'Recebimento')
    pdc.add_job('Integration', bi_recebimentos, 'Recebimento')
    #pdc.add_job('Integration', polos_parceiros_e_proprios, 'Recebimento')
    #pdc.add_job('Integration', bi_parcelas, 'Recebimento')
    
    #External
    pdc.add_job_external(pipeline,'Integration', base_zeus, 'Cobranca')
    pdc.add_job_external(pipeline,'Integration', titulos_vertia, 'Vertia')
    pdc.add_job_external(pipeline,'Integration', bi_carteira_cobranca, 'Cobranca')
    pdc.add_job_external(pipeline,'Integration', bi_acordos_promessas, 'Acordos')
    pdc.add_job_external(pipeline,'Integration', bi_contrato, 'Acordos')
    pdc.add_job_external(pipeline,'Integration', bi_originais, 'Acordos')
    pdc.add_job_external(pipeline,'Integration', polos_parceiros_e_proprios, 'Acordos')
    pdc.add_job_external(pipeline,'Integration', ciclo_remat, 'CicloRemat')
    
    #Business
    pdc.add_job('Business', fat_recebimento, 'Recebimentos')
    
    pipeline_task_group = pdc.create_pipeline_task_group()
    
    t_start >> pipeline_task_group >> t_end