from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging

#codigo novo
# ORIGINAIS GROUP 
def join_originais_group(bi_originais):
    win = Window.partitionBy(f.col("COD_TITULO")).orderBy(f.col("DAT_PROCESSAMENTO_ORI").desc())  
    df_bi_originais = (bi_originais
                            .withColumn("row", f.row_number().over(win))
                            .filter((f.col("row") == '1'))) 
    
    df_bi_originais = (df_bi_originais.select(f.col('COD_TITULO'),
                                              f.col('COD_CONTRATO_ORI'),
                                              f.col('COD_PARCELAMENTO_ORI'),
                                              f.col('NUM_MES_COMPETENCIA'),
                                              f.col('NUM_ANO_COMPETENCIA'),
                                              f.col('NUM_PARCELA'),
                                              f.col('IND_NATUREZA_REMATRICULA'),
                                              f.col('STA_TITULO'),
                                              f.col('DSC_NATUREZA_TITULO'),
                                              f.col('NOM_NATUREZA_TITULO'),
                                              f.col('DAT_VENCIMENTO')
                                             ))
    
    return df_bi_originais
    
    
    
# ACORDOS GROUP 
def join_acordos_group(bi_acordos_promessas):    
    win = Window.partitionBy(f.col("COD_PARCELAMENTO")).orderBy(f.col("DAT_PROCESSAMENTO").desc())   
    df_bi_acordos_promessas = (bi_acordos_promessas
                                    .withColumn("row", f.row_number()
                                    .over(win))
                                    .filter((f.col("row") == '1')))  
    
    df_bi_acordos_promessas = df_bi_acordos_promessas.select(f.col("DAT_PROCESSAMENTO"),
                                                             f.col("TIP_TP_MATRICULA"),
                                                             f.col("COD_CONTRATO"),
                                                             f.col("DSC_MARCA_CONTRATO"),
                                                             f.col("COD_CLIENTE"),
                                                             f.col("NOM_NM_CLIENTE"),
                                                             f.col("COD_PARCELAMENTO"),
                                                             f.col("DAT_CRIACAO_PARCELAMENTO"),
                                                             f.col("TIP_TP_PARCELAMENTO"),
                                                             f.col("NUM_QTDE_PARCELAS"),
                                                             f.col("VLR_TOTAL"),
                                                             f.col("VLR_PRINCIPAL"),
                                                             f.col("VLR_DESC_PRINCIPAL"),
                                                             f.col("VLR_MULTA"),
                                                             f.col("VLR_DESC_MULTA"),
                                                             f.col("VLR_JUROS_MORA"),
                                                             f.col("VLR_JUROS_FINANC"),
                                                             f.col("VLR_DESC_JUROS_FINANC"),
                                                             f.col("VLR_CORRECAO_MONETARIA"),
                                                             f.col("VLR_DESC_CORRECAO_MONETARIA"),
                                                             f.col("VLR_TAXA_NEGOCIACAO"),
                                                             f.col("VLR_DESC_TAXA_NEGOCIACAO"),
                                                             f.col("DSC_GRUPO_USUARIO"),
                                                             f.col("DSC_ATENDIMENTO"),
                                                             f.col("NOM_US_CRIACAO_PARCELAMENTO"),
                                                             f.col("STA_CANCELAMENTO")
                                                            )

    return df_bi_acordos_promessas


# PARCELAS GROUP 
def join_parcelas_group(bi_parcelas):    
   
    win = Window.partitionBy(f.col("COD_PARCELAMENTO_PAR"),f.col("COD_PARCELA")).orderBy(f.col("DAT_PROCESSAMENTO").desc())   
    df_bi_parcelas = (bi_parcelas
                   .withColumn("row", f.row_number().over(win))
                   .filter((f.col("row") == '1')))   
    
    df_bi_parcelas = df_bi_parcelas.select(f.col('COD_PARCELAMENTO_PAR'),
                                           f.col('COD_PARCELA'),
                                           f.col('COD_CONTRATO'),
                                           f.col('COD_TITULO'),
                                           f.col('NUM_TITULO'),
                                           f.col('DAT_PAGAMENTO'),
                                           f.col('VLR_PAGAMENTO'),
                                           f.col('DAT_VENCIMENTO'),
                                           f.col('VLR_PARCELA')
                                          )
    
    return df_bi_parcelas

#######################################################################################################################


#-- 1� JOIN ACORDOS X PARCELAS
def join_parcelas_acordos(df_acordos_promessas, df_parcelas):
    df_acordos_promessas = (df_acordos_promessas.join(df_parcelas,
                                  df_acordos_promessas['COD_PARCELAMENTO'] == df_parcelas['COD_PARCELAMENTO_PAR'], "left"))
      
    
    return (df_acordos_promessas
            .drop(df_parcelas['COD_CONTRATO'])
            .drop(df_acordos_promessas['DAT_PROCESSAMENTO'])
            .drop(df_parcelas['COD_PARCELAMENTO_PAR']) 
            .drop(df_acordos_promessas['COD_CLIENTE'])
           )
        

## EMPACOTAMENTO
def join_empac(df_acordos_promessas, df_originais, bi_ciclo_remat):
    
    df_empac = (df_originais.filter(
                                (f.col('NOM_NATUREZA_TITULO') == 'MENSALIDADE') &
                                (f.col('IND_NATUREZA_REMATRICULA') == 'S' ) &
                                (f.col('NUM_ANO_COMPETENCIA') == f.year(f.current_date()))
                    ))
                    
    df_empac = df_empac.select(f.col('COD_PARCELAMENTO_ORI'),f.col('NOM_NATUREZA_TITULO'),f.col('NUM_ANO_COMPETENCIA'),f.col('IND_NATUREZA_REMATRICULA'))
    
    df_acordos_promessas = (df_acordos_promessas.join(df_empac,
                                  df_acordos_promessas['COD_PARCELAMENTO'] == df_empac['COD_PARCELAMENTO_ORI'], "left"))
                                  
    df_acordos_promessas = (df_acordos_promessas.join(bi_ciclo_remat,
                                  df_acordos_promessas['NOM_SISTEMA'] == bi_ciclo_remat['NOM_SISTEMA'], "left"))

    win = Window.partitionBy(f.col("CHAVE")).orderBy(f.col("CHAVE").desc())
    df_acordos_promessas = (df_acordos_promessas
                          .withColumn("row", f.row_number().over(win))
                          .filter((f.col("row") == '1')))
    
    # CODIGO DE EMPAC
    df_acordos_promessas = (df_acordos_promessas
                            .withColumn("COD_EMPAC",
                            f.when((f.to_date(date_format(f.col('DAT_CRIACAO_PARCELAMENTO'),"yyyy-MM-dd"),"yyyy-MM-dd") >= f.to_date(date_format(f.col('DAT_INICIO'),"yyyy-MM-dd"),"yyyy-MM-dd")) & (f.to_date(date_format(f.col('DAT_CRIACAO_PARCELAMENTO'),"yyyy-MM-dd"),"yyyy-MM-dd") <= f.to_date(date_format(f.col('DAT_INICIO'),"yyyy-MM-dd"),"yyyy-MM-dd")) & (f.col('IND_NATUREZA_REMATRICULA') == 'S' ) & (f.col('NUM_ANO_COMPETENCIA') == f.year(f.current_date())), f.col('NOM_CICLO'))
                  ))     
     
    return (df_acordos_promessas
           #.drop(df_empac['DAT_VENCIMENTO'])
            #.drop(df_empac['COD_TITULO'])
            #.drop(df_empac['COD_CLIENTE_ORI'])
            #.drop(df_empac['COD_CONTRATO_ORI'])
            .drop(df_empac['COD_PARCELAMENTO_ORI'])
            #.drop(df_empac['COD_PARCELAMENTO_ORI'])
            .drop(bi_ciclo_remat['NOM_SISTEMA'])
            .drop(bi_ciclo_remat['NUM_ANO'])
            .drop(bi_ciclo_remat['NUM_SEMESTRE'])
            .drop(bi_ciclo_remat['execution_ts'])
            #.drop(df_empac['VLR_LIQUIDO'])
            #.drop(df_empac['NUM_CONTADOR_TELA_REMAT'])
            #.drop(ciclo_remat['NOM_CICLO'])
            #.drop(bi_ciclo_remat['NOM_SISTEMA'])
            #.drop(bi_ciclo_remat['NUM_ANO'])
            #.drop(bi_ciclo_remat['NUM_SEMESTRE'])
            #.drop(ciclo_remat['DAT_INICIO'])
            #.drop(ciclo_remat['DAT_FIM'])
            )


           
           
#--3� TIPO CURSO
#TABELA DUPLICADA !!!! ATENÇÃO 
#COD_CPFCGC_PES
def join_contratos(df_acordos_promessas, bi_contratos):
    df_acordos_promessas = (df_acordos_promessas.join(bi_contratos,
                                  df_acordos_promessas["COD_CONTRATO"] == bi_contratos["COD_CONTRATO"], "left"))


    df_acordos_promessas =  (df_acordos_promessas.withColumn("COD_CPFCGC_PES", f.when(f.col("TIP_MATRICULA") == "PRESENCIAL",
                            f.concat(
                                   f.lpad(f.col("COD_FILIAL"),3,'0'), f.lit(""), f.substring(f.col('COD_CONTRATO_ORIGEM'), 2, 15)
                                    )
                                                                                )
                            .otherwise(
                               f.concat(f.lit("EAD"),f.lit(""), f.col("COD_CONTRATO_ORIGEM"))
                                      )
                                                            )
                            )
                        
    return (df_acordos_promessas
            .drop(bi_contratos['COD_CONTRATO'])
            .drop(bi_contratos['DAT_PROCESSAMENTO'])
            .drop(bi_contratos['COD_REGISTRO'])
            .drop(bi_contratos['COD_CLIENTE'])
            .drop(bi_contratos['DSC_SITUACAO_CONTRATO'])
            .drop(bi_contratos['execution_ts'])
           )
           
#--4� SIUTACAO ALUNO
def join_zeus_atual(df_acordos_promessas, bi_zeus):  
    df_zeus = (bi_zeus.filter(~(f.col('TIP_ALUNO')== "ACORDO RAID")))
    df_zeus = (df_zeus.select(f.col('COD_RA_ZEUS'),f.col('STA_OPERACAO_ZEUS'),f.col('TIP_CURSO_ZEUS'),f.col('COD_SITUACAO_ACADEMICA'),f.col('DSC_SITUACAO_ACADEMICA')))
    
    df_acordos_atual = (df_acordos_promessas.filter((f.year(f.col('DAT_CRIACAO_PARCELAMENTO')) == f.year(f.current_date())) & (f.month(f.col('DAT_CRIACAO_PARCELAMENTO')) == f.month(f.current_date()))))
    df_acordos_atual = (df_acordos_atual.join(df_zeus,
                                  df_acordos_atual['COD_CPFCGC_PES'] == df_zeus['COD_RA_ZEUS'], "inner"))
    
    df_acordos_atual = df_acordos_atual.select(f.col('COD_PARCELAMENTO'),f.col('STA_OPERACAO_ZEUS'),f.col('TIP_CURSO_ZEUS'),f.col('COD_SITUACAO_ACADEMICA'))
  
    return (df_acordos_atual
            #.drop(df_zeus['COD_RA_ZEUS'])   
            #.drop(df_acordos_atual['COD_PARCELAMENTO'])
           )
           
def join_zeus_hist(df_acordos_promessas, bi_zeus, df_acordos_atual):  
    
    df_zeus = (bi_zeus.filter(f.col('TIP_ALUNO')== "ACORDO RAID")) 
    df_acordos_hist = (df_acordos_promessas.join(df_zeus,
                                  df_acordos_promessas['COD_PARCELAMENTO'] == df_zeus['COD_RA_ZEUS'], "inner"))
    
    df_acordos_hist = df_acordos_hist.select(f.col('COD_PARCELAMENTO'),f.col('STA_OPERACAO_ZEUS'),f.col('TIP_CURSO_ZEUS'),f.col('COD_SITUACAO_ACADEMICA'))
   
    df_total = df_acordos_hist.union(df_acordos_atual)
    
    df_acordos_promessas = (df_acordos_promessas.join(df_total,
                                  df_acordos_promessas['COD_PARCELAMENTO'] == df_total['COD_PARCELAMENTO'], "left"))
                                  
    win = Window.partitionBy(f.col("CHAVE")).orderBy(f.col("CHAVE").desc())  
    df_acordos_promessas = (df_acordos_promessas 
                          .withColumn("row", f.row_number().over(win))
                          .filter((f.col("row") == '1')))
    
    return (df_acordos_promessas
            .drop(df_total['COD_PARCELAMENTO'])   
            #.drop(df_acordos_atual['COD_RA_ZEUS'])
           )     
    

#-- 6� MARCA ALUNOS VERTIA
def join_vertia(df_acordos_promessas, bi_titulos_vertia):    
    df_acordos_promessas = (df_acordos_promessas.join(bi_titulos_vertia,
                                  f.ltrim(f.rtrim(df_acordos_promessas['COD_CONTRATO'])) == f.ltrim(f.rtrim(bi_titulos_vertia['COD_CONTRATO'])), "left"))
      
    #df_acordos_promessas = (df_acordos_promessas.withColumn('CARTEIRA', f.lit('VERTIA')))
    
    
    return (df_acordos_promessas
            .drop(bi_titulos_vertia['COD_CONTRATO'])
            .drop(bi_titulos_vertia['COD_TITULO'])
            .drop(bi_titulos_vertia['DAT_PAGAMENTO'])
            .drop(bi_titulos_vertia['STA_TITULO'])
            .drop(bi_titulos_vertia['COD_CPFCGC_PES'])
            .drop(bi_titulos_vertia['execution_ts'])
           )
           
#-- DIAS ATRASO
def join_dias_atraso(df_acordos_promessas, df_originais):
    #group by
    bi_originais =  (df_originais.groupBy('COD_PARCELAMENTO_ORI')
                                .agg((f.min(f.to_date(date_format(f.col('DAT_VENCIMENTO'),"yyyy-MM-dd"),"yyyy-MM-dd"))).alias('DAT_MENOR_VENCIMENTO'))) 
    
    df_acordos_promessas = (df_acordos_promessas.join(bi_originais,
                                  df_acordos_promessas['COD_PARCELAMENTO'] == bi_originais['COD_PARCELAMENTO_ORI'], "left"))
    
    return (df_acordos_promessas
            .drop(bi_originais['COD_PARCELAMENTO_ORI'])
           )
 
 # Polos
def join_polos(df_acordos_promessas, bi_polos_parceiros_e_proprios): 
    df_polos_parceiros_e_proprios = bi_polos_parceiros_e_proprios.select(f.col('TIP_POLO'),
                                                                   f.col('COD_CLBR'),
                                                                   f.col('COD_OLMP'),
                                                                   f.col('NOM_UNDE_SIST'),
                                                                   f.col('NOM_GRNT_NGCO'),
                                                                   f.col('NOM_GSRO_DRTR_UNDE'),
                                                                   f.col('NOM_GRPO_ECMC_GSRO'),
                                                                   f.col('NOM_GRPO_ECMC'),
                                                                   f.col('NOM_DRTR_RGNL'))
    
    df_acordos_promessas = (df_acordos_promessas.join(df_polos_parceiros_e_proprios,
                                  df_acordos_promessas['COD_FILIAL'] == df_polos_parceiros_e_proprios['COD_CLBR'], "left"))
                                  
    win = Window.partitionBy(f.col("CHAVE")).orderBy(f.col("CHAVE").desc())  
    df_acordos_promessas = (df_acordos_promessas 
                          .withColumn("row", f.row_number().over(win))
                          .filter((f.col("row") == '1')))
   
    return (df_acordos_promessas
            .drop(bi_polos_parceiros_e_proprios['execution_ts'])
           )
        
    
def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):
    bi_originais = inputs['bi_originais']
    bi_acordos_promessas = inputs['bi_acordos_promessas']
    bi_zeus = inputs['base_zeus']
    bi_parcelas = inputs['bi_parcelas']
    bi_contratos = inputs['bi_contrato']
    bi_titulos_vertia = inputs['titulos_vertia']
    bi_ciclo_remat = inputs['ciclo_remat'] 
    bi_polos_parceiros_e_proprios = inputs['polos_parceiros_e_proprios']
    
    df_acordos_promessas = join_acordos_group(bi_acordos_promessas)
    df_parcelas = join_parcelas_group(bi_parcelas)
    df_originais = join_originais_group(bi_originais)
    df_acordos_promessas = join_parcelas_acordos(df_acordos_promessas, df_parcelas)
    
    # chave forte
    df_acordos_promessas = (df_acordos_promessas
                        .withColumn("CHAVE",
                        f.concat(f.concat(f.col('COD_PARCELA'),f.col('COD_PARCELAMENTO')),f.col('COD_CONTRATO'))
              ))
    
    # TIP PARCELA
    df_acordos_promessas = (df_acordos_promessas
                            .withColumn("TIP_PARCELA",
                            f.when((f.col('COD_PARCELA') == "1") & (f.col("VLR_PAGAMENTO").isNull()), "PROMESSA")
                            .when((f.col('COD_PARCELA') == "1") & (~(f.col("VLR_PAGAMENTO").isNull())), "ACORDO")
                            .when((~(f.col('COD_PARCELA') == "1")) & ((f.col("VLR_PAGAMENTO").isNull())) & (f.to_date(date_format(f.col('DAT_VENCIMENTO'),"yyyy-MM-dd"),"yyyy-MM-dd") > f.current_date()), "COLCHAO")
                            .when((~(f.col('COD_PARCELA') == "1")) & ((f.col("VLR_PAGAMENTO").isNull())) & (f.to_date(date_format(f.col('DAT_VENCIMENTO'),"yyyy-MM-dd"),"yyyy-MM-dd") < f.current_date()), "COLCHAO EM ATRASO")
                            .when((~(f.col('COD_PARCELA') == "1")) & (~(f.col("VLR_PAGAMENTO").isNull())) , "COLCHAO PAGO")
                        ))
						
						
    ## NOME SISTEMA
    df_acordos_promessas =  (df_acordos_promessas.withColumn("NOM_SISTEMA", f.when(f.substring(f.col("COD_CONTRATO"), 1, 6) == f.lit("OLIMPO"),
                                                     f.lit("OLIMPO"))
                                            .otherwise(
                                                f.concat(f.lit("COLABORAR"))
                                            )))
    
    df_acordos_promessas = join_empac(df_acordos_promessas, df_originais, bi_ciclo_remat)
    
 
    df_acordos_promessas = join_dias_atraso(df_acordos_promessas, df_originais)
    
    #dias atraso
    df_acordos_promessas = (df_acordos_promessas.withColumn("NUM_DIAS_ATRASO", 
                      f.floor(
                          f.datediff(f.current_date(), f.col("DAT_MENOR_VENCIMENTO")))
                      ))         
    
    #df_acordos_promessas = join_parcelas(df_acordos_promessas, df_parcelas)
    #df_acordos_promessas = join_originais(df_acordos_promessas, df_originais)
    df_acordos_promessas = join_contratos(df_acordos_promessas, bi_contratos)
    df_acordos_atual = join_zeus_atual(df_acordos_promessas, bi_zeus)
    df_acordos_promessas = join_zeus_hist(df_acordos_promessas, bi_zeus, df_acordos_atual)
    df_acordos_promessas = join_vertia(df_acordos_promessas, bi_titulos_vertia)  
    df_acordos_promessas = join_polos(df_acordos_promessas, bi_polos_parceiros_e_proprios)  
    
    
    

    #-- 5� CARTEIRA
    df_acordos_promessas = (
        df_acordos_promessas
        .withColumn("NOM_CARTEIRA", 
            f.when((f.col("TIP_MATRICULA")=='PRESENCIAL') & (f.col('NOM_MARCA_CONTRATO').isin(['ANHANGUERA','UNIDERP'])), 'AEDU PRESENCIAL')
            .when((f.col("TIP_MATRICULA")=='EAD') & (f.col('NOM_MARCA_CONTRATO').isin(['ANHANGUERA','UNIDERP'])), 'AEDU EAD')
            .when((f.col("TIP_MATRICULA")=='PRESENCIAL') & (f.col('NOM_MARCA_CONTRATO').isin(['FAMA','PITAGORAS','UNIC','UNIME','UNOPAR','UNIRONDON'])), 'DM PRESENCIAL')
            .when((f.col("TIP_MATRICULA")=='EAD') & (f.col('NOM_MARCA_CONTRATO').isin(['UNIME','UNOPAR','PITAGORAS','UNIASSELVI','PITAGORAS','FAMA-MACAPA','UNIC','UNIRONDON'])), 'UNOPAR EAD')
    ))
  
    # -- 8� SITUACAO PARCELA Case no campo DS_ST_TITULO criacao do novo campo DSC_SITUACAO_PARCELA
    df_acordos_promessas = (
        df_acordos_promessas
        .withColumn("DSC_SITUACAO_PARCELA", 
            f.when(f.col("VLR_PAGAMENTO").isNotNull(), 'PAGA')
            .when((f.col("VLR_PAGAMENTO").isNull()) & (f.col('DAT_VENCIMENTO') <= f.current_date() - 1), 'EM ATRASO')
            .when((f.col("VLR_PAGAMENTO").isNull()) & (f.col('DAT_VENCIMENTO') >= f.current_date() - 1), 'A VENCER')
            .otherwise(f.col('VLR_PAGAMENTO'))
    ))
    
  
    df_acordos_promessas = (
        df_acordos_promessas
        .withColumn("NUM_DIAS_ATRASO", 
        f.datediff('DAT_VENCIMENTO', 'DAT_CRIACAO_PARCELAMENTO')
    ))
    
    win = Window.partitionBy(f.col("CHAVE")).orderBy(f.col("CHAVE").desc())  
    df_acordos_promessas = (df_acordos_promessas 
                          .withColumn("row", f.row_number().over(win))
                          .filter((f.col("row") == '1')))
    
   
    return df_acordos_promessas