from pyspark.sql import functions as f
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_course_course = inputs['df_course_course']

    logging.info("Executando transformações na tabela Course")

    df_course_course = (df_course_course.select(
        f.col("code").alias("COD_COD_CURS").cast("string"),
        f.col("coordinator_id").alias("COD_CORD").cast("string"),
        f.col("course_type_code").alias("IND_TIP_CURS").cast("string"),
        f.col("created_by").alias("RGT_CRCO_CURS").cast("string"),
        f.col("created_date").alias("DAT_CRCO_CURS").cast("string"),
        f.col("id").alias("COD_CURS").cast("string"),
        f.col("last_modified_by").alias("USR_ULTM_MDFO_CURS").cast("string"),
        f.col("last_modified_date").alias("DAT_ULTM_STCO_CURS").cast("string"),
        f.col("mec_code").alias("COD_CDGO_MEC").cast("string"),
        f.col("name").alias("NOM_CURS").cast("string"),
        f.col("partner_id").alias("COD_PCRA_CURS").cast("string"),
        f.col("removed").alias("IND_RMVD_CURS").cast("boolean"),
        f.col("status").alias("STA_STTS_CURS").cast("string"),
        f.col("tutor_id").alias("COD_TTOR").cast("string"),
        f.col("url_code").alias("DSC_CDGO_URL_CURS").cast("string")
        ))

    return df_course_course