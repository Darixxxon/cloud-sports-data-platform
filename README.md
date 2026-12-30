# Cloud Sports Data Platform (Strava ETL/ELT Pipeline)

Zautomatyzowany, chmurowy pipeline **Data Engineering** przetwarzający dane treningowe ze **Strava API** zgodnie z architekturą **Medallion (Bronze → Silver → Gold)** przy użyciu **Azure Data Lake Gen2**, **Databricks (PySpark + Delta Lake + Unity Catalog)**, **Terraforma** oraz **GitHub Actions**.

---

## Architektura projektu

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
```

### Decyzje architektoniczne
* **Połączenie Azure ADLS Gen2 + Databricks Free Edition:** W ramach subskrypcji *Azure for Students* polityki regionalne blokowały utworzenie płatnego workspace'u Azure Databricks. Zamiast rezygnować z chmurowego Data Lake'a, warstwa składowania (**ADLS Gen2**) została wdrożona w **Terraformie** na Azure, a przetwarzanie (**PySpark + Delta Lake + Unity Catalog**) zrealizowano w **Databricks Free Edition**. Oba środowiska spina automatyczny skrypt synchronizacji wykorzystujący `azure-storage-file-datalake` i `databricks-sdk`.
* **Pobieranie wycofanego sprzętu (`retired` gear):** Endpoint Stravy `GET /api/v3/athlete` zwraca wyłącznie aktywny sprzęt. Skrypt ekstrakcji identyfikuje brakujące `gear_id` bezpośrednio w pobranych aktywnościach i dociąga je pojedynczo z endpointu `GET /api/v3/gear/{id}`, dzięki czemu historia zużycia butów/rowerów w warstwie Gold jest kompletna.
* **Notebooki jako kod (`.py`):** Transformacje PySpark są utrzymywane lokalnie w repozytorium w formacie Databricks Source (`.py`) i wdrażane automatycznie przez SDK (`deploy_notebooks.py`), co zapewnia pełną kontrolę wersji w Gicie.
* **Idempotentne zarządzanie Jobem:** Skrypt `deploy_job.py` działa w modelu *create or update* po nazwie joba (`sports_data_pipeline`), a `run_job.py` wyszukuje ID dynamicznie, bez zależności od lokalnego pliku `.env`.

---

## Stos technologiczny

* **Język i przetwarzanie:** Python 3.12, Pandas, PySpark, Delta Lake
* **Chmura i składowanie:** Azure Data Lake Storage Gen2 (ADLS Gen2), Databricks Unity Catalog
* **Infrastructure as Code (IaC):** Terraform
* **Orkiestracja i CI/CD:** Databricks Jobs (Serverless), Databricks SDK, GitHub Actions
* **Wizualizacja:** Databricks AI/BI Dashboards

---

## Struktura repozytorium

```text
cloud-sports-data-platform/
├── .github/
│   └── workflows/
│       └── pipeline.yml          # Automatyczny workflow CI/CD (GitHub Actions)
├── databricks/
│   ├── 01_bronze_to_silver.py    # Czyszczenie, deduplikacja, jednostki analityczne (Delta)
│   └── 02_silver_to_gold.py      # JOIN ze sprzętem i miesięczne agregacje (Delta)
├── docs/
│   ├── dashboard_overview.png    # Zrzuty ekranu dashboardu
│   └── dashboard_gear.png
├── infrastructure/               # Pliki Terraform (provisioning Azure ADLS Gen2)
├── src/
│   ├── extract_strava.py         # Ekstrakcja aktywności i sprzętu (w tym retired) ze Stravy
│   ├── upload_data.py            # Upload plików Parquet do Azure ADLS Gen2 (bronze)
│   ├── sync_azure_to_databricks.py # Synchronizacja Azure -> Unity Catalog Volume (w RAM)
│   ├── deploy_notebooks.py       # Eksport/aktualizacja notebooków .py na Databricks
│   ├── deploy_job.py             # Tworzenie/aktualizacja Databricks Joba z kodu
│   ├── run_job.py                # Uruchomienie Joba i oczekiwanie na status
│   └── run_pipeline.py           # Główny runner spinający wszystkie 6 kroków E2E
├── .env.example
├── requirements.txt
└── README.md
```

---

## Warstwy danych (Medallion Architecture)

* **Bronze (`raw_strava` / ADLS Gen2):** Zanonimizowane, surowe dane treningowe i sprzętowe zapisane w formacie Parquet (usunięto wrażliwe pola, m.in. ślady GPS).
* **Silver (`silver_activities`, `silver_gear`):** Tabele Delta Lake po deduplikacji (`activity_id`, `gear_id`), standaryzacji typów oraz wyliczeniu metryk (`distance_km`, `moving_time_min`, `avg_speed_kmh`, `pace_min_per_km`).
* **Gold (`gold_activities_enriched`, `gold_monthly_summary`):** Gotowe do analizy modele analityczne — tabela faktów wzbogacona o wymiary sprzętu (nazwa, typ, flaga `is_gear_retired`, łączny przebieg) oraz miesięczne agregacje w podziale na dyscyplinę sportową.

---

## Dashboard (Databricks AI/BI)

Przykładowa wizualizacja danych z warstwy Gold (ponad **9 400 km**, **819 h** i **965 treningów**):

![Dashboard Overview](docs/dashboard_overview.png)
![Dashboard Gear & Pace](docs/dashboard_gear.png)

---

## Uruchomienie lokalne

1. **Sklonuj repozytorium i aktywuj środowisko wirtualne:**
   ```bash
   git clone [https://github.com/darixxxon/cloud-sports-data-platform.git](https://github.com/darixxxon/cloud-sports-data-platform.git)
   cd cloud-sports-data-platform
   python -m venv venv
   source venv/bin/activate   # Windows: .\venv\Scripts\activate
   pip install -r requirements.txt
   ```

2. **Skonfiguruj zmienne środowiskowe w pliku `.env`:**
   ```env
   STRAVA_CLIENT_ID="your_client_id"
   STRAVA_CLIENT_SECRET="your_client_secret"
   STRAVA_REFRESH_TOKEN="your_refresh_token"

   AZURE_STORAGE_CONNECTION_STRING="your_connection_string"

   DATABRICKS_HOST="[https://dbc-xxxxxxxx-xxxx.cloud.databricks.com](https://dbc-xxxxxxxx-xxxx.cloud.databricks.com)"
   DATABRICKS_TOKEN="dapi_your_token"
   DATABRICKS_USER_PATH="/Users/your_email@example.com"
   ```

3. **Uruchom pełny pipeline end-to-end:**
   ```bash
   python src/run_pipeline.py
   ```

---

## Automatyzacja (GitHub Actions)

Workflow `.github/workflows/pipeline.yml` uruchamia się automatycznie wg harmonogramu (`cron`), przy zmianach w `src/` lub `databricks/` na gałęzi `main` oraz ręcznie (`workflow_dispatch`). Wymagane **GitHub Repository Secrets**:

* `STRAVA_CLIENT_ID`
* `STRAVA_CLIENT_SECRET`
* `STRAVA_REFRESH_TOKEN`
* `AZURE_STORAGE_CONNECTION_STRING`
* `DATABRICKS_HOST`
* `DATABRICKS_TOKEN`
* `DATABRICKS_USER_PATH`

---

## Możliwe kierunki rozwoju
* Przejście z `overwrite` na inkrementalny **`Delta MERGE` (UPSERT)** w warstwie Silver.
* Dodanie automatycznych testów jakości danych (**Data Quality checks**) przed zapisem do Gold.
* Eksport warstwy Gold do interaktywnej aplikacji **Streamlit**.