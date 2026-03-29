from pyspark.sql import functions as f
from pyspark.sql import Window


def execute(spark, inputs, parameters=None, dynamic_parameters=None):
    
    df_bi_carteira_cobranca = inputs['bi_carteira_cobranca']

   #-- 1� JOIN ORIGINAIS X CICLO REMAT
def join_agencia(df_bi_carteira_cobranca):
    df = (df_bi_carteira_cobranca.filter(
                                (f.col('NOM_NATUREZA_TITULO') == 'MENSALIDADE') &
                                (f.col('IND_NATUREZA_REMATRICULA') == 'S' ) &
                                (f.col('NUM_ANO_COMPETENCIA') == f.year(f.current_date()))
                            ))
    

    df = (df.join(df_ciclo_remat,
                                  (df['SISTEMA'] == df_ciclo_remat['NOM_CICLO']), "left"))
      
    
    return (df
            .drop(df_ciclo_remat['NOM_SISTEMA'])
            .drop(df_ciclo_remat['NUM_ANO'])
            .drop(df_ciclo_remat['NUM_SEMESTRE'])
            .drop(df_ciclo_remat['DAT_INICIO_REMAT'])
           )