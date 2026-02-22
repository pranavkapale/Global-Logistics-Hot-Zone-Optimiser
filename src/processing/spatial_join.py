from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, count
from pyspark.sql.types import StringType
import h3
import geopandas as gpd
from shapely.geometry import shape
import os
import shutil

# Configuration
INPUT_DIR = "data/landing"
ZONE_GEOJSON = "data/reference/taxi_zones.geojson"
OUTPUT_DIR = "data/gold_hot_zones"
H3_RESOLUTION = 9 # Need to find suitable resolution using trials on sample data; 9 is ~1km² which is reasonable for city-level analysis.

def process_hotzones():
    spark = SparkSession.builder \
        .appName("Spatial-Join-HotZones") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    print(f"Starting Spatial Join Processor (process_hotzones)...")
    print(f"Input Directory: {INPUT_DIR}")

    # Check inputs
    if not os.path.exists(INPUT_DIR):
        print(f"ERROR: Input directory {INPUT_DIR} not found.")
        return
        
    files = [f for f in os.listdir(INPUT_DIR) if f.endswith(".parquet")]
    if not files:
        print(f"No parquet files found in {INPUT_DIR}. Skipping processing.")
        return

    # Load Demand Data
    try:
        df_demand = spark.read.option("mergeSchema", "true").parquet(INPUT_DIR)
        print(f"Loaded demand data with {df_demand.count()} records.")
    except Exception as e:
        print(f"Error reading parquet files: {e}")
        return

    # Load Taxi Zones GeoJSON
    if not os.path.exists(ZONE_GEOJSON):
        print(f"ERROR: Reference GeoJSON {ZONE_GEOJSON} not found. Ensure minio-setup ran or file exists.")
        return
        
    print("Loading Taxi Zones...")
    gdf_zones = gpd.read_file(ZONE_GEOJSON)
    # Ensure LocationID is int for joining
    if 'location_id' in gdf_zones.columns:
        gdf_zones['location_id'] = gdf_zones['location_id'].astype(int)
    elif 'LocationID' in gdf_zones.columns:
        gdf_zones['location_id'] = gdf_zones['LocationID'].astype(int)
    
    # Create Broadcast Mapping: LocationID -> H3 Index (Centroid)
    # Rationale: Specific H3 point indexing requires raw GPS. 
    # With Zone IDs, we map the Zone Centroid to H3 as a spatial proxy.
    zone_h3_map = {}
    for idx, row in gdf_zones.iterrows():
        try:
            centroid = row.geometry.centroid
            h_idx = h3.geo_to_h3(centroid.y, centroid.x, H3_RESOLUTION)
            lid = int(row.location_id)
            zone_h3_map[lid] = h_idx
        except Exception as e:
            continue

    print(f"Mapped {len(zone_h3_map)} zones to H3 resolution {H3_RESOLUTION}.")

    @udf(returnType=StringType())
    def map_zone_to_h3(zone_id):
        if zone_id is None:
            return None
        try:
            return zone_h3_map.get(int(zone_id))
        except:
            return None

    # Processing
    # PULocationID = Pickup Location 
    target_col = 'PULocationID'
    if target_col not in df_demand.columns:
        print(f"Column {target_col} not found in data. Columns: {df_demand.columns}")
        return

    print("Aggregating demand by H3 Index...")
    df_enriched = df_demand.withColumn("h3_index", map_zone_to_h3(col(target_col)))
    
    df_hot_zones = df_enriched.filter(col("h3_index").isNotNull()) \
        .groupBy("h3_index") \
        .agg(count("*").alias("trip_count")) \
        .orderBy(col("trip_count").desc())

    # Caching for further actions to avoid recomputation
    df_hot_zones.cache()
    count_rows = df_hot_zones.count()
    print(f"Identified {count_rows} unique hot zones.")

    if os.path.exists(OUTPUT_DIR):
        shutil.rmtree(OUTPUT_DIR)
        
    # Better to save to delta when frequently updated and need to preserve history
    df_hot_zones.write.mode("overwrite").parquet(OUTPUT_DIR)
    print(f"Results saved to {OUTPUT_DIR}")
    
    df_hot_zones.show(5)

if __name__ == "__main__":
    process_hotzones()
