import os
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

load_dotenv()

def run_databricks_job(job_id: int) -> None:
    w = WorkspaceClient()
    print(f"Uruchamiam Databricks Job ID: {job_id}...")

    run = w.jobs.run_now_and_wait(job_id=job_id)

    print(f"Zakończono! Status: {run.state.result_state}")
    print(f"Link do logów: {run.run_page_url}")

if __name__ == "__main__":
    run_databricks_job(job_id=int(os.getenv("DATABRICKS_JOB_ID")))