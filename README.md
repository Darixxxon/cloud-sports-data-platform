# Cloud Sports Data Platform (Strava ETL/ELT Pipeline)

An automated, cloud-based **Data Engineering** pipeline that extracts, transforms, and analyzes workout data from the **Strava API** following the **Medallion Architecture (Bronze → Silver → Gold)** using **Azure Data Lake Gen2**, **Databricks (PySpark + Delta Lake + Unity Catalog)**, **Terraform**, and **GitHub Actions**.

Designed as a scalable foundation evolving into a **Personal AI Coach & Performance Prediction** system combining training load analytics (CTL/ATL/TSB), ML-based race predictions, and LLM-powered coaching recommendations.

---

## Architecture

```mermaid
flowchart LR
    A[Strava API<br/>Activities & Gear] -->|Python Requests| B[Local / CI Runner<br/>Anonymized Parquet]
    B -->|Azure SDK| C[(Azure ADLS Gen2<br/>Container: bronze)]
    C -->|Databricks SDK<br/>in-memory sync| D[(Unity Catalog Volume<br/>/Volumes/.../raw_strava)]
    D -->|01_bronze_to_silver.py| E[(Delta Lake<br/>Silver Layer)]
    E -->|02_silver_to_gold.py| F[(Delta Lake<br/>Gold Layer)]
    F --> G[Databricks AI/BI<br/>Dashboards]

    subgraph IaC & CI/CD
        T[Terraform<br/>Azure ADLS Gen2]
        GH[GitHub Actions<br/>Scheduled & Push CI/CD]
    end

    subgraph Roadmap: AI Coach & ML
        F -.-> H[Feature Engineering<br/>CTL / ATL / TSB / ACWR]
        H -.-> I[ML Predictions<br/>Race Times & Fatigue]
        I -.-> J[LLM Coaching Agent<br/>goals.yaml + Weekly Plan]
    end
```

### Architectural Decisions
* **Azure ADLS Gen2 + Databricks Free Edition:** Within an *Azure for Students* subscription, regional policies blocked provisioning a managed Azure Databricks workspace. To keep a real cloud Data Lake without losing Lakehouse capabilities, storage (**ADLS Gen2**) is provisioned via **Terraform** on Azure, while compute and governance (**PySpark + Delta Lake + Unity Catalog**) run on **Databricks Free Edition**. Both environments are bridged by an automated synchronization script using `azure-storage-file-datalake` and `databricks-sdk`.
* **Retrieving Retired Gear:** Strava's `GET /api/v3/athlete` endpoint only returns active gear. The extraction script detects missing `gear_id` values referenced in activity history and fetches them individually from `GET /api/v3/gear/{id}`, ensuring accurate lifetime mileage for retired shoes and bikes in the Gold layer.
* **Notebooks as Code (`.py`):** PySpark transformations are maintained locally in version control using Databricks Source format (`.py`) and deployed programmatically via SDK (`deploy_notebooks.py`).
* **Idempotent Job Orchestration:** `deploy_job.py` implements a *create or update* pattern by job name (`sports_data_pipeline`), while `run_job.py` resolves the Job ID dynamically without relying on static IDs in `.env`.

---

## Tech Stack

* **Language & Processing:** Python 3.12, Pandas, PySpark, Delta Lake
* **Cloud & Storage:** Azure Data Lake Storage Gen2 (ADLS Gen2), Databricks Unity Catalog
* **Infrastructure as Code (IaC):** Terraform
* **Orchestration & CI/CD:** Databricks Jobs (Serverless), Databricks SDK, GitHub Actions
* **Visualization:** Databricks AI/BI Dashboards

---

## Repository Structure

```text
cloud-sports-data-platform/
├── .github/
│   └── workflows/
│       └── pipeline.yml            # Automated CI/CD workflow (GitHub Actions)
├── databricks/
│   ├── 01_bronze_to_silver.py      # Cleaning, deduplication, analytical metrics (Delta)
│   └── 02_silver_to_gold.py        # Gear enrichment JOIN & monthly aggregations (Delta)
├── docs/
│   ├── dashboard_overview.png      # Dashboard screenshots
│   └── dashboard_gear.png
├── infrastructure/                 # Terraform configuration (Azure ADLS Gen2)
├── src/
│   ├── extract_strava.py           # Strava API extraction (activities + active & retired gear)
│   ├── upload_data.py              # Upload Parquet files to Azure ADLS Gen2 (bronze)
│   ├── sync_azure_to_databricks.py # In-memory sync Azure -> Unity Catalog Volume
│   ├── deploy_notebooks.py         # Deploy/update .py notebooks in Databricks
│   ├── deploy_job.py               # Create/update Databricks Job via SDK
│   ├── run_job.py                  # Trigger Job and wait for completion
│   └── run_pipeline.py             # End-to-end runner executing all 6 steps
├── .env.example
├── requirements.txt
└── README.md
```

---

## Data Layers (Medallion Architecture)

* **Bronze (`raw_strava` / ADLS Gen2):** Anonymized raw activity and gear datasets stored as Parquet files (sensitive fields such as GPS routes are stripped during extraction).
* **Silver (`silver_activities`, `silver_gear`):** Deduplicated Delta Lake tables (`activity_id`, `gear_id`) with standardized types and derived metrics (`distance_km`, `moving_time_min`, `avg_speed_kmh`, `pace_min_per_km`).
* **Gold (`gold_activities_enriched`, `gold_monthly_summary`):** Analytics-ready tables — a fact table enriched with gear dimensions (name, type, `is_gear_retired`, lifetime distance) and monthly aggregations grouped by sport type.

---

## Dashboard (Databricks AI/BI)

Interactive analytics built directly on top of the Gold layer (**9,400+ km**, **819 h**, and **965 workouts**):

![Dashboard Overview](docs/dashboard_overview.png)
![Dashboard Gear & Pace](docs/dashboard_gear.png)

---

## Local Setup

1. **Clone the repository and activate a virtual environment:**
   ```bash
   git clone [https://github.com/](https://github.com/)darixxxon/cloud-sports-data-platform.git
   cd cloud-sports-data-platform
   python -m venv venv
   source venv/bin/activate   # Windows: .\venv\Scripts\activate
   pip install -r requirements.txt
   ```

2. **Configure environment variables in `.env`:**
   ```env
   STRAVA_CLIENT_ID="your_client_id"
   STRAVA_CLIENT_SECRET="your_client_secret"
   STRAVA_REFRESH_TOKEN="your_refresh_token"

   AZURE_STORAGE_CONNECTION_STRING="your_connection_string"

   DATABRICKS_HOST="[https://dbc-xxxxxxxx-xxxx.cloud.databricks.com](https://dbc-xxxxxxxx-xxxx.cloud.databricks.com)"
   DATABRICKS_TOKEN="dapi_your_token"
   DATABRICKS_USER_PATH="/Users/your_email@example.com"
   ```

3. **Run the full end-to-end pipeline:**
   ```bash
   python src/run_pipeline.py
   ```

---

## Automation (GitHub Actions)

The `.github/workflows/pipeline.yml` workflow runs automatically on a schedule (`cron`), on pushes to `main` touching `src/` or `databricks/`, and manually via `workflow_dispatch`. Required **GitHub Repository Secrets**:

* `STRAVA_CLIENT_ID`
* `STRAVA_CLIENT_SECRET`
* `STRAVA_REFRESH_TOKEN`
* `AZURE_STORAGE_CONNECTION_STRING`
* `DATABRICKS_HOST`
* `DATABRICKS_TOKEN`
* `DATABRICKS_USER_PATH`

---

## Roadmap

### Data Engineering Enhancements
* Migrate Silver layer writes from `overwrite` to incremental **`Delta MERGE` (UPSERT)**.
* Add automated **Data Quality checks** prior to promoting data to Silver and Gold tables.

### Personal AI Coach & Performance Prediction
* **Training Load Feature Engineering (`gold_training_features`):** Compute **ATL** (7-day Fatigue), **CTL** (42-day Fitness), **TSB** (Form), **ACWR** (injury risk ratio), and week-over-week volume trends in PySpark.
* **Performance & Fatigue Prediction (`gold_predictions`):** Race time forecasting (5k / 10k / Half Marathon / Marathon) starting with Riegel's formula and evolving into ML regression models (`scikit-learn` / `LightGBM`) trained on recent fitness and pace history.
* **Goal-Aware LLM Coaching Agent:** Combine personal goals and schedule constraints (`goals.yaml`) with the latest 14–28 days of Databricks metrics to generate personalized weekly training plans and fatigue alerts delivered via Telegram/Discord/email or a **Streamlit** app.