import boto3

import pandas as pd

s3 = boto3.resource('s3')

#for bucket in s3.buckets.all():
#    print(bucket.name)

Z = pd.DataFrame({'x':[1,2,3], 'y':['a','b','c']})
Z.to_csv('Z.csv')

s3.Bucket('cdl-planejamentocaixa-us-east-1-660894085742-dev-business').upload_file(Filename='Z.csv', Key='Z.csv')