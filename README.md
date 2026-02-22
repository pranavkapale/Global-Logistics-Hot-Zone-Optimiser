# Global Logistics Hot-Zone Optimizer 🚛 📍

## 📌 Overview
**Global Logistics Hot-Zone Optimizer** is a high-performance spatial data engineering pipeline designed to identify logistics "hot zones" using trajectory data (currently static  timezoe not time windowed). By leveraging **Uber H3** hexagonal indexing and **Apache Spark**, the system analyzes massive GPS datasets to detect high-demand areas and optimize fleet distribution.

This project simulates a production-grade logistics environment, utilizing a medallion (multi-hop) architecture to process raw pings into actionable spatial insights.

**Key Features:**
* **Scalable Ingestion:** Batch ingestion of raw GPS/Trajectory data.
* **H3 Spatial Indexing:** Uses Uber H3 for high-performance spatial partitioning and aggregation.
* **Neighborhood Correlation:** Performs spatial joins with administrative boundaries (NYC Taxi Zones) to contextualize demand.
* **Medallion Architecture:** Follows Bronze (Raw), Silver (H3 Indexed), and Gold (Hot Zones) data layers.
* **Docker Ready:** Complete containerized environment for easy deployment.

---

## 🏗 Architecture
The pipeline follows a multi-hop architecture:

1.  **Bronze (Raw):** Landing zone for GeoJSON/CSV/Parquet pings.
2.  **Silver (Enriched):** Points indexed by H3 at high resolution (Res 9).
3.  **Gold (Analytics):** Aggregated demand counts mapped to H3 cells and neighborhoods.
4.  **Visualize:** Interactive Folium heatmaps displaying logistics hot zones.

## 🛠 Tech Stack
* **Compute:** [Apache Spark 3.5](https://spark.apache.org/) (PySpark)
* **Spatial Engines:** [Uber H3](https://h3geo.org/), [Apache Sedona](https://sedona.apache.org/)
* **Storage:** [MinIO](https://min.io/) (S3-Compatible) or Local Disk
* **Orchestration:** [Apache Airflow](https://airflow.apache.org/)
* **Infrastructure:** Docker & Docker Compose

---

## 🚀 How to Run

### Prerequisites
* [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running.

### 1. Build & Start Infrastructure
Start the Spark cluster, MinIO storage, and Airflow services with a single command:

```bash
docker-compose up -d
```
*Note: This may take a few minutes on the first run to pull images and initialize the Airflow database.*

### 2. Run the Pipeline
Access the Airflow UI to manage the pipeline:
1. Open [http://localhost:8081](http://localhost:8081) in your browser.
2. Login with `airflowAdmin` / `AdminPassword`.
3. Locate the `logistics_hotzone_pipeline` DAG.
4. Toggle the DAG to **ON** and click the **Trigger DAG** button (Release Play button).

This will:
1. **Ingest Data:** Move raw files to the landing zone and MinIO.
2. **Process Hotzones:** Run the Spark spatial join job to generate insights.

### 3. Verify Results
*   **Spark Master UI:** [http://localhost:8080](http://localhost:8080)
*   **MinIO Console:** [http://localhost:9001](http://localhost:9001) (`minIOadmin`/`random@Passs123`)
*   **Airflow UI:** [http://localhost:8081](http://localhost:8081) (`airflowAdmin`/`AdminPassword`)

---

## 🛠 Simple Local Testing (Dev)

If you prefer running without Docker for rapid development:

### 1. Setup Virtual Environment
```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Execute Locally
```powershell
python src/ingestion/ingest.py
python src/processing/spatial_join.py
```

---

## 📊 Insights & Visuals

### Geospatial Visualization (Folium)
Open `src/analysis/hot_zone.ipynb` in VS Code or Jupyter and run all cells to see the interactive heatmap.

---

## 🛠 Troubleshooting


