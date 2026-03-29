financial_instalment = {
    "DatasetName": "FINANCIAL_INSTALMENT",
    "Active": True,
    #"SourceSystem": "financial_instalment",
    "NumOfDpus": 8,
        "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [
                    {
                        "MaskFields": []
                    }
                ]
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "ReadOptions": [
                    #    {"OptionName": "delimiter", "OptionValue": "|"},
                    #    {"OptionName": "header", "OptionValue": "true"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {
                "Coalesce": 18
            }
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.financial_instalment",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_financial_instalment",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "FINANCIAL_INSTALMENT"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

financial_instalment_charge = {
    "DatasetName": "FINANCIAL_INSTALMENT_CHARGE",
    "Active": True,
    #"SourceSystem": "financial_instalment_charge",
    "NumOfDpus": 8,
        "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [
                    {
                        "MaskFields": []
                    }
                ]
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "ReadOptions": [
                    #    {"OptionName": "delimiter", "OptionValue": "|"},
                    #    {"OptionName": "header", "OptionValue": "true"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {
                "Coalesce": 18
            }
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.financial_instalment_charge",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_financial_instalment_charge",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "FINANCIAL_INSTALMENT_CHARGE"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

financial_payment_plan = {
    "DatasetName": "FINANCIAL_PAYMENT_PLAN",
    "Active": True,
    #"SourceSystem": "financial_payment_plan",
    "NumOfDpus": 8,
        "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [
                    {
                        "MaskFields": []
                    }
                ]
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "ReadOptions": [
                    #    {"OptionName": "delimiter", "OptionValue": "|"},
                    #    {"OptionName": "header", "OptionValue": "true"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {
                "Coalesce": 18
            }
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.payment_plan",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_payment_plan",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "FINANCIAL_PAYMENT_PLAN"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

payment_charge = {
    "DatasetName": "PAYMENT_CHARGE",
    "Active": True,
    #"SourceSystem": "payment_charge",
    "NumOfDpus": 8,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [
                    {
                        "MaskFields": []
                    }
                ]
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "ReadOptions": [
                    #    {"OptionName": "delimiter", "OptionValue": "|"},
                    #    {"OptionName": "header", "OptionValue": "true"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {
                "Coalesce": 18
            }
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.payment_charge",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_payment_charge",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "PAYMENT_CHARGE"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

payment_credit_card = {
    "DatasetName": "PAYMENT_CREDIT_CARD",
    "Active": True,
    #"SourceSystem": "payment_credit_card",
    "NumOfDpus": 8,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [
                    {
                        "MaskFields": []
                    }
                ]
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "ReadOptions": [
                    #    {"OptionName": "delimiter", "OptionValue": "|"},
                    #    {"OptionName": "header", "OptionValue": "true"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {
                "Coalesce": 18
            }
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.payment_credit_card",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_payment_credit_card",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "PAYMENT_CREDIT_CARD"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}