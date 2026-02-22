import pandas as pd
import folium
from folium.plugins import HeatMap
import h3
import os

INPUT_DIR = "data/gold_hot_zones"
OUTPUT_DIR = "data/analysis_output"
OUTPUT_FILE = "hot_zone_map.html"

def generate_heatmap():
    print("Starting Heatmap Generation...")
    
    if not os.path.exists(INPUT_DIR):
        print(f"source data {INPUT_DIR} not found. Run processing first.")
        return

    if not os.path.exists(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)

    try:
        df = pd.read_parquet(INPUT_DIR)
        print(f"Loaded {len(df)} hot zones from {INPUT_DIR}.")
    except Exception as e:
        print(f"Error loading Parquet: {e}")
        return

    if df.empty:
        print("Dataframe is empty. No map to generate.")
        return

    print("Converting H3 indices to coordinates...")
    def get_lat_lon(h3_idx):
        try:
            return h3.h3_to_geo(h3_idx)
        except:
            return None

    df['coords'] = df['h3_index'].apply(get_lat_lon)
    df = df.dropna(subset=['coords'])
    
    if df.empty:
        print("No valid coordinates found.")
        return

    # Extract lat/lon
    df['lat'] = df['coords'].apply(lambda x: x[0])
    df['lon'] = df['coords'].apply(lambda x: x[1])

    # Initialize Base Map (NYC Centered)
    # We could calculate center dynamically: [df['lat'].mean(), df['lon'].mean()]
    center_lat, center_lon = 40.7128, -74.0060 # Default NYC
    if not df.empty:
        center_lat = df['lat'].mean()
        center_lon = df['lon'].mean()

    m = folium.Map(location=[center_lat, center_lon], zoom_start=11, tiles='CartoDB positron')

    # Prepare HeatData: [lat, lon, weight]
    # Normalize weights maybe? Folium HeatMap handles raw counts, but capping might be good visually.
    # For now, raw counts.
    heat_data = df[['lat', 'lon', 'trip_count']].values.tolist()

    HeatMap(heat_data, radius=15, blur=10, max_zoom=13).add_to(m)

    output_path = os.path.join(OUTPUT_DIR, OUTPUT_FILE)
    m.save(output_path)
    print(f"Map saved successfully to {output_path}")

if __name__ == "__main__":
    generate_heatmap()
