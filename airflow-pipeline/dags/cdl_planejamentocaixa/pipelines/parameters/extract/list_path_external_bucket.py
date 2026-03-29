__SRCBUCKET = "ktech-datalake-raw-data"
__DESTBUCKET = "cdl-planejamentocaixa-us-east-1-660894085742-dev-landing"

LIST_EXTERNAL_BUCKET = [
    #FINANCIAL_PAYMENT_PLAN
    {
        "srcbucket": f"{__SRCBUCKET}",
        "destbucket": f"{__DESTBUCKET}",
        "path_folder": "mysql/financial/financial_payment_plan",
        "name_folder": "financial_payment_plan"
    },
    #FINANCIAL_INSTALMENT
    {
        "srcbucket": f"{__SRCBUCKET}",
        "destbucket": f"{__DESTBUCKET}",
        "path_folder": "mysql/financial/financial_instalment",
        "name_folder": "financial_instalment"
    },
    #FINANCIAL_INSTALMENT_CHARGE
    {
        "srcbucket": f"{__SRCBUCKET}",
        "destbucket": f"{__DESTBUCKET}",
        "path_folder": "mysql/financial/financial_instalment_charge",
        "name_folder": "financial_instalment_charge"
    },
    #PAYMENT_CHARGE
    {
        "srcbucket": f"{__SRCBUCKET}",
        "destbucket": f"{__DESTBUCKET}",
        "path_folder": "mysql/payment/payment_charge",
        "name_folder": "payment_charge"
    },
    #PAYMENT_CREDIT_CARD
    {
        "srcbucket": f"{__SRCBUCKET}",
        "destbucket": f"{__DESTBUCKET}",
        "path_folder": "mysql/payment/payment_credit_card",
        "name_folder": "payment_credit_card"
    }
]