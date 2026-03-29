
kcs_analise_financeira = {
    "DatasetName": "KCS_ANALISE_FINANCEIRA",
    "Active": True,
    "SourceSystem": "Dynamics",
    "NumOfDpus": 8,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [
                    {
                        "MaskFields": []
                    }
                ],
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "ReadOptions": [
                    ],
                    "RepartitionValue": 100,
                }
            ],
            "Output": {"Coalesce": 12},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.relacionamento_aluno.transformations.raw_integration.account",
                "Parameters": [],
            },
            "Input": [
                {
                    'InputAlias': "df_kcs_analise_financeira",
                    'Delete': False,
                    'ReadFormat': 'parquet',
                    'RepartitionValue': 100,
                    'DatasetName': "KCS_ANALISE_FINANCEIRA"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}
