bi_titulos_vertia = {
    "DatasetName": "BI_TITULOS_VERTIA",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.titulos_vertia",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_titulos_vertia",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "TITULOS_VERTIA",
                },
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}