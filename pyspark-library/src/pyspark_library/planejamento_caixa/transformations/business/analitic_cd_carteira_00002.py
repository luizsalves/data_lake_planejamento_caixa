import pyspark
from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import SparkSession

def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):
    
    df_analitic_cd_carteira_00002 = inputs['cd_carteira']
        
       # df_analitic_cd_carteira_00001  = spark.read.parquet("s3a://cdl-planejamentocaixa-us-east-1-660894085742-dev-business/CD_CARTEIRA/part-00000-7b767c50-420f-496b-be2d-18ec6824f6be-c000.snappy.parquet", encoding='ISO-8859-1', header=True, sep=";")
        
    df_analitic_cd_carteira_00002 = df_analitic_cd_carteira_00002.groupBy('DAT_PROCESSAMENTO','CLS_MARCA_CONTRATO','COD_FILIAL',
                                        'EST_UF_FILIAL').agg(f.sum(f.col('VLR_SALDO_DEV_VENC')/1000).cast('decimal(38,2)').alias('SALDO_DEV_VENC-K'),
                                        f.count(f.col('COD_FILIAL')).alias('QTDE')).where(f.col('QTDE')>'0').orderBy('DAT_PROCESSAMENTO',
                                        'CLS_MARCA_CONTRATO','COD_FILIAL','EST_UF_FILIAL')
                             
    return df_analitic_cd_carteira_00002