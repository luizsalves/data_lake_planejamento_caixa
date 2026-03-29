from pyspark.sql import functions as f
from pyspark.sql import Window


def execute(spark, inputs, parameters=None, dynamic_parameters=None):
    df = inputs['df_bi_carteira_cobranca']

    win = Window.partitionBy('COD_CONTRATO').orderBy(
        f.col("DAT_PROCESSAMENTO").desc())

    df = (df.select(
        f.row_number().over(win).alias("row"),
        'COD_CONTRATO',
        'TIP_MATRICULA',
        'CLS_MARCA_CONTRATO',
        'COD_CLIENTE',
        'TIP_CONTRATO',
        'CLS_SITUACAO_CONTRATO',
        'DAT_PROCESSAMENTO',
        'NOM_AGENCIA_EXTERNA',
        'COD_CONTRATO_ORIGEM',
        f.to_date(f.col('DAT_PROCESSAMENTO'), 'dd/MM/yyyy').alias('DAT_PROCESSAMENTO'))
        .filter('row == 1')
        .distinct()
        .withColumn('COD_CONTRATO', f.row_number().over(Window.orderBy((f.to_date(f.col('DAT_PROCESSAMENTO'), 'dd/MM/yyyy')))))
        .drop('row'))

    return (df.select('COD_CONTRATO',
                      'TIP_MATRICULA',
                      'CLS_MARCA_CONTRATO',
                      'COD_CLIENTE',
                      'TIP_CONTRATO',
                      'CLS_SITUACAO_CONTRATO',
                      'DAT_PROCESSAMENTO',
                      'NOM_AGENCIA_EXTERNA',
                      'COD_CONTRATO_ORIGEM'))