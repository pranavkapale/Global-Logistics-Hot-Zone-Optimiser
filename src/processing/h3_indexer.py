from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, lit
from pyspark.sql.types import StringType
import h3
import os
import geopandas as gpd
from shapely.geometry import shape

# Configuration
INPUT_DIR = "data/landing"
OUTPUT_DIR = "data/silver_h3"
ZONE_GEOJSON = "data/reference/taxi_zones.geojson"
H3_RESOLUTION = 9

def get_h3_index(lat, lon):
    if lat is None or lon is None:
        return None
    try:
        return h3.geo_to_h3(lat, lon, H3_RESOLUTION)
    except:
        return None

def process_h3_indexing():
    spark = SparkSession.builder \
        .appName("H3-Indexer") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # Create UDF for direct lat/lon indexing
    h3_udf = udf(get_h3_index, StringType())

    if not os.path.exists(INPUT_DIR):
        print(f"No data found in {INPUT_DIR}. Please run watcher.py first.")
        return

    # Read Parquet files
    try:
        df = spark.read.parquet(INPUT_DIR)
        print(f"Loaded data from {INPUT_DIR} with {df.count()} records.")
    except Exception as e:
        print(f"Error reading input data: {e}")
        return
    
    # Check for Lat/Lon columns
    has_coords = "pickup_latitude" in df.columns and "pickup_longitude" in df.columns
    
    if has_coords:
        print("Found coordinate columns. Indexing using Lat/Lon...")
        df_indexed = df.withColumn("h3_index", h3_udf(col("pickup_latitude"), col("pickup_longitude")))
    
    else:
        print("Lat/Lon columns not found. Checking for PULocationID...")
        if "PULocationID" not in df.columns:
            print("Error: Neither coordinates nor PULocationID found. Cannot proceed.")
            return

        print("Using PULocationID to map to H3 (Zone Centroids)...")
        
        # Load Taxi Zones and create mapping
        if not os.path.exists(ZONE_GEOJSON):
            print(f"Error: Reference GeoJSON {ZONE_GEOJSON} not found.")
            return
            
        gdf_zones = gpd.read_file(ZONE_GEOJSON)
        
        # Normalize ID column
        if 'location_id' in gdf_zones.columns:
            gdf_zones['location_id'] = gdf_zones['location_id'].astype(int)
        elif 'LocationID' in gdf_zones.columns:
            gdf_zones['location_id'] = gdf_zones['LocationID'].astype(int)
            
        # Create mapping dictionary: LocationID -> H3 Index
        zone_h3_map = {}
        for idx, row in gdf_zones.iterrows():
            try:
                centroid = row.geometry.centroid
                h_idx = h3.geo_to_h3(centroid.y, centroid.x, H3_RESOLUTION)
                lid = int(row.location_id)
                zone_h3_map[lid] = h_idx
            except Exception as e:
                continue
                
        # UDF for Zone ID mapping
        @udf(returnType=StringType())
        def map_zone_to_h3(zone_id):
            if zone_id is None:
                return None
            try:
                return zone_h3_map.get(int(zone_id))
            except:
                return None
        
        df_indexed = df.withColumn("h3_index", map_zone_to_h3(col("PULocationID")))

    # Filter out null indices
    df_final = df_indexed.filter(col("h3_index").isNotNull())
    
    # Write to Silver Layer
    print(f"Writing indexed data to {OUTPUT_DIR}...")
    df_final.write.mode("overwrite").partitionBy("h3_index").parquet(OUTPUT_DIR)
    print(f"H3 Indexing complete. Data saved to {OUTPUT_DIR}")

if __name__ == "__main__":
    process_h3_indexing()
