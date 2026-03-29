acordos_olimpo = {
    "DatasetName": "ACORDOS_OLIMPO",
    "Active": True,
    #"SourceSystem": "",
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
                        {"OptionName": "delimiter", "OptionValue": "|"},
                        {"OptionName": "header", "OptionValue": "true"},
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.acordos_olimpo",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_acordos_olimpo",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "ACORDOS_OLIMPO"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

alunsitu_ead = {
    "DatasetName": "ALUNSITU_EAD",
    "Active": True,
    #"SourceSystem": "",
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
                        {"OptionName": "delimiter", "OptionValue": "|"},
                        {"OptionName": "header", "OptionValue": "true"},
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.alunsitu_ead",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_alunsitu_ead",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "ALUNSITU_EAD"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

alunsitu_presencial = {
    "DatasetName": "ALUNSITU_PRESENCIAL",
    "Active": True,
    #"SourceSystem": "",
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
                        {"OptionName": "delimiter", "OptionValue": "|"},
                        {"OptionName": "header", "OptionValue": "true"},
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.alunsitu_presencial",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_alunsitu_presencial",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "ALUNSITU_PRESENCIAL"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

faturamento_ead = {
    "DatasetName": "FATURAMENTO_EAD",
    "Active": True,
    #"SourceSystem": "",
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
                        {"OptionName": "delimiter", "OptionValue": "|"},
                        {"OptionName": "header", "OptionValue": "true"},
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.faturamento_ead",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_faturamento_ead",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "FATURAMENTO_EAD"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

faturamento_presencial = {
    "DatasetName": "FATURAMENTO_PRESENCIAL",
    "Active": True,
    #"SourceSystem": "",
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
                        {"OptionName": "delimiter", "OptionValue": "|"},
                        {"OptionName": "header", "OptionValue": "true"},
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.faturamento_presencial",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_faturamento_presencial",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "FATURAMENTO_PRESENCIAL"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

recebimento_presencial = {
    "DatasetName": "RECEBIMENTO_PRESENCIAL",
    "Active": True,
    #"SourceSystem": "",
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
                        {"OptionName": "delimiter", "OptionValue": "|"},
                        {"OptionName": "header", "OptionValue": "true"},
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.recebimento_presencial",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_recebimento_presencial",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "RECEBIMENTO_PRESENCIAL"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

recebimento_ead = {
    "DatasetName": "RECEBIMENTO_EAD",
    "Active": True,
    #"SourceSystem": "",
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
                        {"OptionName": "delimiter", "OptionValue": "|"},
                        {"OptionName": "header", "OptionValue": "true"},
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.recebimento_ead",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_recebimento_ead",
                    "Delete": False, 
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "RECEBIMENTO_EAD"}
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}