from pyspark.sql import functions as f
from pyspark.sql import Window
from pyspark.sql import types as T


def execute(spark, inputs, parameters=None, dynamic_parameters=None):

    df_sit_ead = inputs['alunsitu_ead']
    df_sit_pre = inputs['alunsitu_presencial']
    
    df_sit_ead = df_sit_ead.select(f.col('COD_UNDE_ALNO_ESPC'),f.col('STCO_ACDM'),f.col('TIP_CURS'),f.col('STCO_ACDM'),f.col('DAT_STCO_ACDM'))
    df_sit_pre = df_sit_pre.select(f.col('COD_UNDE_ALNO_ESPC'),f.col('STCO_ACDM'),f.col('TIP_CURS'),f.col('STCO_ACDM'),f.col('DAT_STCO_ACDM'))
    
  
    return (
        df_sit_ead.union(df_sit_pre)
    )