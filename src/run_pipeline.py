import subprocess
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
SRC_DIR = BASE_DIR / "src"

STEPS = [
    ("1/6 Extract danych ze Stravy", SRC_DIR / "extract_strava.py"),
    ("2/6 Upload danych do Azure ADLS Gen2 (Bronze)", SRC_DIR / "upload_data.py"),
    ("3/6 Synchronizacja Azure -> Databricks Volume", SRC_DIR / "sync_azure_to_databricks.py"),
    ("4/6 Aktualizacja notebooków na Databricks", SRC_DIR / "deploy_notebooks.py"),
    ("5/6 Utworzenie / aktualizacja Databricks Joba", SRC_DIR / "deploy_job.py"),
    ("6/6 Uruchomienie Databricks Joba (Silver -> Gold)", SRC_DIR / "run_job.py"),
]


def run_step(name: str, script_path: Path) -> None:
    print(f"\n=== {name} ===")
    if not script_path.exists():
        raise FileNotFoundError(f"Nie znaleziono pliku: {script_path}")

    subprocess.run(
        [sys.executable, str(script_path)],
        check=True,
        cwd=BASE_DIR,
    )


def main() -> None:
    print("Start całego pipeline'u sports-data...")
    for step_name, script_path in STEPS:
        run_step(step_name, script_path)
    print("\nPipeline zakończony sukcesem!")


if __name__ == "__main__":
    main()