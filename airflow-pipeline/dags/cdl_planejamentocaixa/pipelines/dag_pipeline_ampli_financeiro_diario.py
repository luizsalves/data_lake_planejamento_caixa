from airflow import DAG
from airflow.version import version
from datetime import datetime, timedelta
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from constructors.pipeline_dag_creator import PipelineDagCreator
from cdl_planejamentocaixa.pipelines.parameters.ampli_financeiro.pipeline import pipeline
from cdl_planejamentocaixa.pipelines.parameters.ampli_financeiro.integration.jobs import *
from cdl_planejamentocaixa.pipelines.parameters.ampli_financeiro.business.jobs import *
from cdl_planejamentocaixa.pipelines.parameters.ampli_financeiro.integration.external_jobs import *
from cdl_planejamentocaixa.pipelines.parameters.extract.extract import data_outher_bucket
 
# Default settings applied to all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}
 

# Using a DAG context manager, you don't have to specify the dag property of each task
with DAG('AmpliFinanceiroDiario',
         start_date=datetime(2021,8,11),
         max_active_runs=3,
         schedule_interval='59 14 2 * *',  # (Cron Diário) https://airflow.apache.org/docs/stable/scheduler.html#dag-runs
         default_args=default_args,
         catchup=False # enable if you don't want historical dag runs to run
         ) as dag:
 
    t_start = DummyOperator(
        task_id='start'
    )

    t_end = DummyOperator(
        task_id='end'
    )
    
    t_pegar_dados_base_sofia = PythonOperator(
        provide_context=True,
        task_id="pegar_dados_base_sofia",
        python_callable=data_outher_bucket
    )
    
    pdc = PipelineDagCreator(pipeline, dag)
 
    #Integration
    pdc.add_job('Integration', financial_instalment, 'RW')
    pdc.add_job('Integration', financial_instalment_charge, 'RW')
    pdc.add_job('Integration', financial_payment_plan, 'RW')
    pdc.add_job('Integration', payment_charge, 'RW')
    pdc.add_job('Integration', payment_credit_card, 'RW')
 
    # EXTERNAL
    pdc.add_job_external(pipeline, 'Integration', course_course, 'RW')
    pdc.add_job_external(pipeline, 'Integration', coupon_coupon, 'RW')
    pdc.add_job_external(pipeline, 'Integration', enrollment_course, 'RW')

    #Business
    pdc.add_job('Business', vpex_faturamento, 'Ampli')
    pdc.add_job('Business', vpex_recebimento, 'Ampli')
    pdc.add_job('Business', vpex_contas_a_receber, 'Ampli')
 
    #pdc.add_job('Business', job_rent_user_mensal,'Mock')
 
    pipeline_task_group = pdc.create_pipeline_task_group()

    t_start>> t_pegar_dados_base_sofia >>pipeline_task_group >> t_end