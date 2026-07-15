import requests
import boto3
import json
from io import BytesIO

# 1. Configuration (Pilot Scope: Paris - 75)
DEPT_CODE = "75" 

# 🔥 NEW URL: EXACT ID extracted from Catalog 'meg-83tjwtg8dyz4vv7h1dqe'
DATASET_ID = "meg-83tjwtg8dyz4vv7h1dqe"
URL = f"https://data.ademe.fr/data-fair/api/v1/datasets/{DATASET_ID}/lines?size=1000&q_ext=code_departement_insee:{DEPT_CODE}"

BUCKET_NAME = "dvf-bronze"
FILE_NAME = f"ademe_dpe_{DEPT_CODE}.json"

# 2. MinIO Client Setup
s3_client = boto3.client(
    's3',
    endpoint_url='http://localhost:9000',
    aws_access_key_id='admin',
    aws_secret_access_key='password123'
)

# 3. Fetch Data from ADEME API
print(f"Fetching ADEME DPE data for Department {DEPT_CODE} (Size: 1000 rows)...")

# Fake Browser Header to bypass the server
headers = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Accept': 'application/json'
}

try:
    response = requests.get(URL, headers=headers, timeout=60)
    response.raise_for_status() 

    # 4. Upload JSON to MinIO
    print(f"Uploading JSON to MinIO bucket '{BUCKET_NAME}'...")
    json_data = json.dumps(response.json()).encode('utf-8')
    file_data = BytesIO(json_data)

    s3_client.upload_fileobj(file_data, BUCKET_NAME, FILE_NAME)
    print("✅ ADEME API Ingestion Successful! Data saved in Bronze layer (MinIO).")

except requests.exceptions.Timeout:
    print("\n[!] Error: ADEME server timeout.")
except requests.exceptions.RequestException as e:
    print(f"\n[!] Network or API Error occurred: {e}")