stg_acordos = {
    "DatasetName": "stg_acordos",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.stg_acordos",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "bi_originais",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_ORIGINAIS",
                },
                {
                    "InputAlias": "bi_acordos_promessas",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_ACORDOS_PROMESSAS",
                },
                {
                    "InputAlias": "bi_parcelas",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_PARCELAS",
                },
                {
                    "InputAlias": "bi_contrato",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_CONTRATO",
                },
                {
                    "InputAlias": "base_zeus",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BASE_ZEUS",
                },
                {
                    "InputAlias": "titulos_vertia",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "TITULOS_VERTIA",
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
