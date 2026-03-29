import pyspark
from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql.types import DateType
from pyspark.sql.functions import to_date
from pyspark.sql.types import StringType
from pyspark.sql import SparkSession
from pyspark.sql import Window

def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):
    
    df_analitic_cd_carteira_00001 = inputs['cd_carteira']
        
       # df_analitic_cd_carteira_00001  = spark.read.parquet("s3a://cdl-planejamentocaixa-us-east-1-660894085742-dev-business/CD_CARTEIRA/part-00000-7b767c50-420f-496b-be2d-18ec6824f6be-c000.snappy.parquet", encoding='ISO-8859-1', header=True, sep=";")
        
    df_analitic_cd_carteira_00001 = df_analitic_cd_carteira_00001.select('DAT_PROCESSAMENTO',
                                         'DSC_SITUACAO_CONTRATO',
                                         'TIP_CURSO',
                                         'TIP_MATRICULA',
                                         'VLR_SALDO_DEV_VENC',
                                         f.lit(1).alias('FREQ_ABS')).withColumn('VLR_SALDO_DEV_VENC',
                                            f.round(f.col('VLR_SALDO_DEV_VENC'),2)).withColumn('DAT_PROCESSAMENTO',
                                            to_date(df_analitic_cd_carteira_00001.DAT_PROCESSAMENTO,'dd/MM/yyyy')).withColumnRenamed('DAT_PROCESSAMENTO',
                                            'DATA').filter(f.col('DATA').isNotNull()|f.col('DSC_SITUACAO_CONTRATO').isNotNull())
                                 
    df_analitic_cd_carteira_00001 = df_analitic_cd_carteira_00001.groupBy('DATA',
                    'TIP_MATRICULA','TIP_CURSO','DSC_SITUACAO_CONTRATO').agg(f.sum(f.col('VLR_SALDO_DEV_VENC')/1000).cast('decimal(38,2)').alias('SALDO_DEV_VENC_K'),
                        f.count(f.col('TIP_MATRICULA')).alias('FREQ_ABS')).where(f.col('FREQ_ABS')>'0').orderBy('DATA','TIP_MATRICULA','TIP_CURSO',
                            'DSC_SITUACAO_CONTRATO').select('DATA','TIP_MATRICULA','TIP_CURSO',
                            'DSC_SITUACAO_CONTRATO','SALDO_DEV_VENC_K','FREQ_ABS')
                         
    pi = Window.partitionBy('DATA','TIP_MATRICULA','TIP_CURSO')
    
    df_analitic_cd_carteira_00001 = df_analitic_cd_carteira_00001.select('DATA','TIP_MATRICULA','TIP_CURSO',
                            'DSC_SITUACAO_CONTRATO','SALDO_DEV_VENC_K','FREQ_ABS',
                            f.sum('FREQ_ABS').over(pi).alias('TOTAL_FREQ_ABS')).orderBy('DATA',
                            'TIP_MATRICULA','TIP_CURSO','DSC_SITUACAO_CONTRATO')
                                          
    df_analitic_cd_carteira_00001 = df_analitic_cd_carteira_00001.select('DATA','TIP_MATRICULA',
                            'TIP_CURSO','DSC_SITUACAO_CONTRATO','SALDO_DEV_VENC_K','FREQ_ABS','TOTAL_FREQ_ABS',
                            (f.round(f.col('FREQ_ABS')/f.col('TOTAL_FREQ_ABS')*100,1).alias('FREQ_REL')).cast("float")).distinct().orderBy('DATA',
                            'TIP_MATRICULA','TIP_CURSO','DSC_SITUACAO_CONTRATO')
                             
    return df_analitic_cd_carteira_00001