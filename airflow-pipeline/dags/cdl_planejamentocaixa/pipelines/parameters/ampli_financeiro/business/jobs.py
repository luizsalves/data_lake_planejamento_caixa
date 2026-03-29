vpex_contas_a_receber = {
    "DatasetName": "vpex_contas_a_receber",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.vpex_contas_a_receber",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "payment_plan",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_PAYMENT_PLAN",
                },
                {
                    "InputAlias": "instalment",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_INSTALMENT",
                },
                {
                    "InputAlias": "course",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "COURSE_COURSE",
                },
                {
                    "InputAlias": "instalment_charge",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_INSTALMENT_CHARGE",
                },
                {
                    "InputAlias": "payment_charge",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "PAYMENT_CHARGE",
                },
                {
                    "InputAlias": "payment_credit_card",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "PAYMENT_CREDIT_CARD",
                },
                {
                    "InputAlias": "coupon",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "COUPON_COUPON",
                },
                {
                    "InputAlias": "enrollment_course",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "ENROLLMENT_COURSE",
                }


            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}

vpex_faturamento = {
    "DatasetName": "vpex_faturamento",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.vpex_faturamento",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "payment_plan",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_PAYMENT_PLAN",
                },
                {
                    "InputAlias": "instalment",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_INSTALMENT",
                },
                {
                    "InputAlias": "course_course",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "COURSE_COURSE",
                },
                {
                    "InputAlias": "instalment_charge",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_INSTALMENT_CHARGE",
                },
                {
                    "InputAlias": "coupon_coupon",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "COUPON_COUPON",
                },
                {
                    "InputAlias": "enrollment_course",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "ENROLLMENT_COURSE",
                }


            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}

vpex_recebimento = {
    "DatasetName": "vpex_recebimento",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.vpex_recebimento",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "enrollment_course",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "ENROLLMENT_COURSE",
                },
                {
                    "InputAlias": "financial_payment_plan",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_PAYMENT_PLAN",
                },
                {
                    "InputAlias": "financial_instalment",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_INSTALMENT",
                },
                {
                    "InputAlias": "course",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "COURSE_COURSE",
                },
                {
                    "InputAlias": "financial_instalment_charge",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FINANCIAL_INSTALMENT_CHARGE",
                },
                {
                    "InputAlias": "payment_charge",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "PAYMENT_CHARGE",
                },
                {
                    "InputAlias": "payment_credit_card",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "PAYMENT_CREDIT_CARD",
                },
                {
                    "InputAlias": "coupon",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "COUPON_COUPON"
                },

            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}