import snowflake.connector
import pandas as pd
import json
import os

# ==========================================
# ⚠️ FILL IN YOUR DETAILS HERE
# ==========================================
USER = 'HARIMAHAJAN108@GMAIL.COM'
PASSWORD = 'Harimahajan@1212'  # <-- Put your real password here
ACCOUNT = 'DAGCDID-WV73577'
WAREHOUSE = 'COMPUTE_WH'
DATABASE = 'GEOPULSE_DB'
SCHEMA = 'DBT_STAGING'

def export_data():
    print("Connecting to Snowflake to export dashboard data...")
    conn = snowflake.connector.connect(
        user=USER, password=PASSWORD, account=ACCOUNT,
        warehouse=WAREHOUSE, database=DATABASE, schema=SCHEMA
    )
    
    # 1. Export Cannibalization Metrics
    print("Fetching cannibalization metrics...")
    query = "SELECT * FROM STORE_CANNIBALIZATION_METRICS"
    df = pd.read_sql(query, conn)
    
    # Save to frontend folder
    output_dir = os.path.join('..', '..', 'frontend', 'public', 'data')
    os.makedirs(output_dir, exist_ok=True)
    
    output_path = os.path.join(output_dir, 'cannibalization.json')
    df.to_json(output_path, orient='records', indent=4)
    print(f"✅ Cannibalization data saved to {output_path}")
    
    conn.close()

if __name__ == "__main__":
    export_data()