import boto3
import requests

BUCKET_NAME = "dvf-bronze"

# Update: Fetching ALL communes of France instead of just Dept 75
GEO_URL = "https://geo.api.gouv.fr/communes"
GEO_FILE_NAME = "geo_communes_france.json"

s3_client = boto3.client(
    's3',
    endpoint_url='http://localhost:9000',
    aws_access_key_id='admin',  
    aws_secret_access_key='password123'  
)

print(f"Fetching all Communes data from {GEO_URL}...")
response_geo = requests.get(GEO_URL)

if response_geo.status_code == 200:
    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=GEO_FILE_NAME,
        Body=response_geo.content
    )
    print("✅ Full Geo API data successfully uploaded to MinIO!")
else:
    print(f"❌ Failed to fetch Geo API data. Status Code: {response_geo.status_code}")