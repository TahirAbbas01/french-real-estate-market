import requests
import boto3
from io import BytesIO

# 1. Configuration (Pilot Scope: Paris - 75)
DEPT_CODE = "75" 
# URL for BAN bulk departmental file
URL = f"https://adresse.data.gouv.fr/data/ban/adresses/latest/csv/adresses-{DEPT_CODE}.csv.gz"
BUCKET_NAME = "dvf-bronze"
FILE_NAME = f"ban_adresses_{DEPT_CODE}.csv.gz"

# 2. MinIO Client Setup
s3_client = boto3.client(
    's3',
    endpoint_url='http://localhost:9000',
    aws_access_key_id='admin',
    aws_secret_access_key='password123'
)

# 3. Data Download (BAN Addresses)
print(f"Downloading BAN data for Department {DEPT_CODE} from {URL}...")
headers = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
}

response = requests.get(URL, headers=headers)
response.raise_for_status() 

# 4. Upload to MinIO
print(f"Uploading BAN data to MinIO bucket '{BUCKET_NAME}'...")
file_data = BytesIO(response.content)
s3_client.upload_fileobj(file_data, BUCKET_NAME, FILE_NAME)

print("BAN Ingestion Successful! Address data saved in the Bronze layer.")