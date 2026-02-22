import os
import shutil
from minio import Minio
from minio.error import S3Error

RAW_DIR = "data/raw_gps"
LANDING_DIR = "data/landing"
# Use 'minio:9000' if running inside Docker network, else 'localhost:9000'
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "password123")
BUCKET_NAME = "logistics-landing"

def setup_minio():
    print(f"Connecting to MinIO at {MINIO_ENDPOINT}...")
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )
    try:
        if not client.bucket_exists(BUCKET_NAME):
            client.make_bucket(BUCKET_NAME)
            print(f"Bucket '{BUCKET_NAME}' created.")
    except Exception as e:
        print(f"MinIO setup warning: {e}. Proceeding with local file moves only if critical.")
        return None
    return client

def ingest_data():
    client = setup_minio()
    
    if not os.path.exists(LANDING_DIR):
        os.makedirs(LANDING_DIR)
        
    print(f"Scanning {RAW_DIR} for new files...")
    
    if not os.path.exists(RAW_DIR):
        print(f"Directory {RAW_DIR} does not exist. Skiping ingestion.")
        return

    files = [f for f in os.listdir(RAW_DIR) if f.endswith('.parquet')]
    
    if not files:
        print("No new files found.")
        return

    for file in files:
        file_path = os.path.join(RAW_DIR, file)
        print(f"Processing file: {file}")
        
        success = False
        if client:
            try:
                client.fput_object(BUCKET_NAME, file, file_path)
                print(f"Uploaded {file} to MinIO bucket '{BUCKET_NAME}'.")
                success = True
            except S3Error as e:
                print(f"Failed to upload to MinIO: {e}")
        
        # Move to landing regardless of MinIO success to simulate processing completion
        # In a real scenario, we might want to keep it if upload failed.
        # Here we move it to landing so Spark can pick it up locally if mapped.
        shutil.move(file_path, os.path.join(LANDING_DIR, file))
        print(f"Moved {file} to landing zone.")

if __name__ == "__main__":
    ingest_data()
