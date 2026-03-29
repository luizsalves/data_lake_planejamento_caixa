alunsitu_ead = {
    "DatasetName": "ALUNSITU_EAD",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.alunsitu_ead",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_alunsitu_ead",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "ALUNSITU_EAD"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

alunsitu_presencial = {
    "DatasetName": "ALUNSITU_PRESENCIAL",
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
                    "ReadFormat": "parquet",
                    "ReadOptions": [
                        {"OptionName": "header", "OptionValue": "true"},
                        #{"OptionName": "delimiter", "OptionValue": ";"},
                    ],
                    "RepartitionValue": 100,
                }
            ],
            "Output": {"Coalesce": 12},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.alunsitu_presencial",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_alunsitu_presencial",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "ALUNSITU_PRESENCIAL"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}