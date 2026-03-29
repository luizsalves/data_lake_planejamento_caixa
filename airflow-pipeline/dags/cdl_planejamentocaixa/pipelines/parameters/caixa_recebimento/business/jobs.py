fat_recebimento = {
    "DatasetName": "fat_recebimento",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.fat_recebimento",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_bi_contrato",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_CONTRATO",
                },
                {
                    "InputAlias": "df_bi_carteira_cobranca",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_CARTEIRA_COBRANCA",
                },
                {
                    "InputAlias": "df_titulos_vertia",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "TITULOS_VERTIA",
                },
                {
                    "InputAlias": "df_bi_originais",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_ORIGINAIS",
                },
                {
                    "InputAlias": "df_bi_acordos_promessas",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_ACORDOS_PROMESSAS",
                },
                {
                    "InputAlias": "df_bi_recebimentos",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_RECEBIMENTOS",
                },                
                {
                    "InputAlias": "df_base_zeus",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BASE_ZEUS",
                },
                {
                    "InputAlias": "df_polos_parceiros_e_proprios",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "POLOS_PARCEIROS_E_PROPRIOS",
                },
                {
                    "InputAlias": "df_ciclo_remat",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "CICLO_REMAT",
                },
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}