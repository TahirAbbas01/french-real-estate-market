import requests

print("🔍 Searching for the new ID of the DPE dataset in the ADEME Catalog...\n")

# This is the main ADEME catalog URL containing the list of all datasets
catalog_url = "https://data.ademe.fr/data-fair/api/v1/datasets?q=DPE logements existants"

try:
    response = requests.get(catalog_url, timeout=15)
    response.raise_for_status()
    data = response.json()
    
    print(f"Total matching datasets found: {data.get('total', 0)}\n")
    
    # Print the name and ID of the first 3 datasets
    for ds in data.get('results', [])[:3]:
        print(f"📌 Title: {ds.get('title')}")
        print(f"🔑 Dataset ID (To be used in the URL): {ds.get('id')}")
        print("-" * 50)
        
except requests.exceptions.RequestException as e:
    print(f"[!] Problem connecting to the Catalog API: {e}")