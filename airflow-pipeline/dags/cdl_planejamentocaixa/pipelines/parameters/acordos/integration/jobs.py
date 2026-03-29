bi_parcelas = {
    "DatasetName": "BI_PARCELAS",
    "Active": True,
    #"SourceSystem": "RAID",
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
                    "ReadFormat": "csv",
                    "ReadOptions": [
                        {"OptionName": "header", "OptionValue": "true"},
                        {"OptionName": "delimiter", "OptionValue": ";"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {"Coalesce": 18},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_parcelas",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_parcelas",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_PARCELAS"
                }
            ],
            "Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_PARCELAMENTO_PAR","COD_PARCELA"], "Coalesce": 1},
            #"Output": {'MergeType': 'Replace/Partition', "Coalesce": 1}
        },
    ],
}

bi_acordos_promessas = {
    "DatasetName": "BI_ACORDOS_PROMESSAS",
    "Active": True,
    #"SourceSystem": "RAID",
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
                    "ReadFormat": "csv",
                    "ReadOptions": [
                        {"OptionName": "header", "OptionValue": "true"},
                        {"OptionName": "delimiter", "OptionValue": ";"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {"Coalesce": 18},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_acordos_promessas",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_acordos_promessas",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_ACORDOS_PROMESSAS"
                }
            ],
            "Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_PARCELAMENTO"], "Coalesce": 1},
            #"Output": {'MergeType': 'Replace/Partition', "Coalesce": 1}
        },
    ],
}

bi_originais = {
    "DatasetName": "BI_ORIGINAIS",
    "Active": True,
    #"SourceSystem": "RAID",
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
                    "ReadFormat": "csv",
                    "ReadOptions": [
                        {"OptionName": "header", "OptionValue": "true"},
                        {"OptionName": "delimiter", "OptionValue": ";"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {"Coalesce": 18},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_originais",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_originais",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_ORIGINAIS"
                }
            ],
            "Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_TITULO"], "Coalesce": 1},
            #"Output": {'MergeType': 'Replace/Partition', "Coalesce": 1}
        },
    ],
}

bi_contrato = {
    "DatasetName": "BI_CONTRATO",
    "Active": True,
    #"SourceSystem": "RAID",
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
                    "ReadFormat": "csv",
                    "ReadOptions": [
                        {"OptionName": "header", "OptionValue": "true"},
                        {"OptionName": "delimiter", "OptionValue": ";"},
                    ],
                    "RepartitionValue": 100,
                }
            ],
            "Output": {"Coalesce": 12},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_contrato",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_contratos",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_CONTRATO"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}