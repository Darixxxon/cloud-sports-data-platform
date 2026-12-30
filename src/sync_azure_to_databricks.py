import io
import os
from azure.storage.filedatalake import DataLakeServiceClient
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

load_dotenv()


def get_azure_client() -> DataLakeServiceClient:
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        raise ValueError("Brak AZURE_STORAGE_CONNECTION_STRING w pliku .env")
    return DataLakeServiceClient.from_connection_string(conn_str)


def sync_file_from_azure_to_databricks(
    azure_client: DataLakeServiceClient,
    dbx_client: WorkspaceClient,
    filesystem_name: str,
    azure_path: str,
    databricks_volume_path: str,
) -> None:
    """Pobiera plik z Azure ADLS Gen2 do pamięci i wysyła go do Databricks Volume."""
    fs_client = azure_client.get_file_system_client(file_system=filesystem_name)
    file_client = fs_client.get_file_client(azure_path)

    download_stream = file_client.download_file()
    file_bytes = download_stream.readall()

    dbx_client.files.upload(
        file_path=databricks_volume_path,
        contents=io.BytesIO(file_bytes),
        overwrite=True,
    )
    print(f"Zsynchronizowano: azure://{filesystem_name}/{azure_path} -> {databricks_volume_path}")


def main():
    azure_client = get_azure_client()

    dbx_client = WorkspaceClient()

    volume_base = "/Volumes/workspace/sports_data/raw_strava"

    files_to_sync = [
        ("strava/activities/strava_activities.parquet", f"{volume_base}/strava_activities.parquet"),
        ("strava/gear/strava_gear.parquet", f"{volume_base}/strava_gear.parquet"),
    ]

    for azure_path, dbx_path in files_to_sync:
        sync_file_from_azure_to_databricks(
            azure_client=azure_client,
            dbx_client=dbx_client,
            filesystem_name="bronze",
            azure_path=azure_path,
            databricks_volume_path=dbx_path,
        )


if __name__ == "__main__":
    main()