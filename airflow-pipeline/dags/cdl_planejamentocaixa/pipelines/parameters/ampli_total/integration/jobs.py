seller_seller_category = {
    "DatasetName": "SELLER_SELLER_CATEGORY",
    "Active": True,
    # "SourceSystem": "seller_seller_category",
    "NumOfDpus": 8,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [{"MaskFields": []}],
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    # "ReadOptions": [
                    #     {"OptionName": "delimiter", "OptionValue": "|"},
                    #     {"OptionName": "header", "OptionValue": "true"},
                    # ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {"Coalesce": 18},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.seller_seller_category",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_seller_cate",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "SELLER_SELLER_CATEGORY",
                }
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

seller_seller_regional = {
    "DatasetName": "SELLER_SELLER_REGIONAL",
    "Active": True,
    # "SourceSystem": "seller_seller_regional",
    "NumOfDpus": 8,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [{"MaskFields": []}],
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    # "ReadOptions": [
                    #     {"OptionName": "delimiter", "OptionValue": "|"},
                    #     {"OptionName": "header", "OptionValue": "true"},
                    # ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {"Coalesce": 18},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.seller_seller_regional",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_seller_regional",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "SELLER_SELLER_REGIONAL",
                }
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

seller_seller_unit = {
    "DatasetName": "SELLER_SELLER_UNIT",
    "Active": True,
    # "SourceSystem": "seller_seller_unit",
    "NumOfDpus": 8,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [{"MaskFields": []}],
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    # "ReadOptions": [
                    #     {"OptionName": "delimiter", "OptionValue": "|"},
                    #     {"OptionName": "header", "OptionValue": "true"},
                    # ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {"Coalesce": 18},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.seller_seller_unit",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_seller_unit",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "SELLER_SELLER_UNIT",
                }
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}

seller_seller = {
    "DatasetName": "SELLER_SELLER",
    "Active": True,
    # "SourceSystem": "seller_seller",
    "NumOfDpus": 8,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [{"MaskFields": []}],
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "parquet",
                    # "ReadOptions": [
                    #     {"OptionName": "delimiter", "OptionValue": "|"},
                    #     {"OptionName": "header", "OptionValue": "true"},
                    # ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {"Coalesce": 18},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.seller_seller",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_seller",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 100,
                    "DatasetName": "SELLER_SELLER",
                }
            ],
            "Output": {
                "MergeType": "Replace/Partition",
                "Coalesce": 1,
                "PartitionKeyList": [],
            },
        },
    ],
}
