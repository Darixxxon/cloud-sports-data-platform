import os
from dotenv import load_dotenv, set_key
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs
from pathlib import Path

load_dotenv()

ENV_PATH = Path(__file__).resolve().parent.parent / ".env"
JOB_NAME = "sports_data_pipeline"


def deploy_job(databricks_user_path: str) -> int:
    w = WorkspaceClient()

    tasks = [
        jobs.Task(
            task_key="bronze_to_silver",
            description="Czyszczenie danych Strava i zapis do tabel Delta (Silver)",
            notebook_task=jobs.NotebookTask(
                notebook_path=f"{databricks_user_path}/01_bronze_to_silver",
                source=jobs.Source.WORKSPACE,
            ),
        ),
        jobs.Task(
            task_key="silver_to_gold",
            description="Łączenie aktywności ze sprzętem i miesięczne agregacje (Gold)",
            depends_on=[jobs.TaskDependency(task_key="bronze_to_silver")],
            notebook_task=jobs.NotebookTask(
                notebook_path=f"{databricks_user_path}/02_silver_to_gold",
                source=jobs.Source.WORKSPACE,
            ),
        ),
        jobs.Task(
            task_key="gold_training_features",
            description="Feature Engineering: ATL, CTL, TSB, ACWR i gotowość treningowa",
            depends_on=[jobs.TaskDependency(task_key="silver_to_gold")],
            notebook_task=jobs.NotebookTask(
                notebook_path=f"{databricks_user_path}/03_gold_training_features",
                source=jobs.Source.WORKSPACE,
            ),
        ),
    ]

    existing_jobs = list(w.jobs.list(name=JOB_NAME))

    if existing_jobs:
        job_id = existing_jobs[0].job_id
        print(f"Znaleziono istniejący Job. Aktualizuję...")
        w.jobs.reset(
            job_id=job_id,
            new_settings=jobs.JobSettings(
                name=JOB_NAME,
                tasks=tasks,
            ),
        )
        print(f"Zaktualizowano Job: {JOB_NAME}")
        return job_id
    else:
        print(f"Tworzę nowy Job: {JOB_NAME}...")
        created_job = w.jobs.create(
            name=JOB_NAME,
            tasks=tasks,
        )
        print(f"Utworzono Job: {JOB_NAME}")
        return created_job.job_id


if __name__ == "__main__":
    user_path = os.getenv("DATABRICKS_PATH_NOTEBOOKS")
    job_id = deploy_job(databricks_user_path=user_path)

    set_key(str(ENV_PATH), "DATABRICKS_JOB_ID", str(job_id))
    print(f"Zaktualizowano DATABRICKS_JOB_ID w pliku .env")