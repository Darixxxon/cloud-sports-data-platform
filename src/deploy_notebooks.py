import base64
import os
from pathlib import Path
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ImportFormat, Language
from dotenv import load_dotenv

load_dotenv()


def upload_notebook(local_path: str, remote_path: str) -> None:
    w = WorkspaceClient()
    content_bytes = Path(local_path).read_bytes()
    encoded = base64.b64encode(content_bytes).decode("utf-8")

    w.workspace.import_(
        path=remote_path,
        content=encoded,
        format=ImportFormat.SOURCE,
        language=Language.PYTHON,
        overwrite=True,
    )
    print(f"Zaktualizowano notebook: {local_path} -> {remote_path}")


if __name__ == "__main__":
    databricks_path = os.getenv("DATABRICKS_PATH_NOTEBOOKS")

    upload_notebook(
        local_path="databricks/01_bronze_to_silver.py",
        remote_path=f"{databricks_path}/01_bronze_to_silver",
    )
    upload_notebook(
        local_path="databricks/02_silver_to_gold.py",
        remote_path=f"{databricks_path}/02_silver_to_gold",
    )
    upload_notebook(
        local_path=str("databricks/03_gold_training_features.py"),
        remote_path=f"{databricks_path}/03_gold_training_features",
    )