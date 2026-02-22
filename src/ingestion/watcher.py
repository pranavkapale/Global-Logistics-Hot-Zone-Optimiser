import os
import time
import shutil
from minio import Minio
from minio.error import S3Error

# Configuration
RAW_DIR = "data/raw_gps"
LANDING_DIR = "data/landing"  # Simulating S3 landing zone locally if MinIO fails
MINIO_ENDPOINT = "localhost:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
BUCKET_NAME = "logistics-landing"

def setup_minio():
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
        print(f"MinIO setup failed: {e}. Falling back to local disk.")
        return None
    return client

def watch_folder():
    client = setup_minio()
    
    if not os.path.exists(LANDING_DIR):
        os.makedirs(LANDING_DIR)
        
    print(f"Watching {RAW_DIR}...")
    
    while True:
        files = [f for f in os.listdir(RAW_DIR) if f.endswith('.parquet')]
        for file in files:
            file_path = os.path.join(RAW_DIR, file)
            print(f"Detected new file: {file}")
            
            if client:
                try:
                    client.fput_object(BUCKET_NAME, file, file_path)
                    print(f"Uploaded {file} to MinIO bucket '{BUCKET_NAME}'.")
                    # Move to landing for local spark access if needed or just mark as processed
                    shutil.move(file_path, os.path.join(LANDING_DIR, file))
                except S3Error as e:
                    print(f"Failed to upload to MinIO: {e}")
            else:
                shutil.copy(file_path, os.path.join(LANDING_DIR, file))
                print(f"Copied {file} to local landing zone.")
                os.remove(file_path)
                
        time.sleep(5)

if __name__ == "__main__":
    watch_folder()
