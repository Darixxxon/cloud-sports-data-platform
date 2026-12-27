import os
from pathlib import Path
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient
from dotenv import load_dotenv


load_dotenv()


def get_datalake_service_client() -> DataLakeServiceClient:
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    return DataLakeServiceClient.from_connection_string(conn_str)


def upload_file_to_adls(
    service_client: DataLakeServiceClient,
    filesystem_name: str,
    local_path: Path,
    remote_path: str,
) -> None:
    """Wgrywa lokalny plik do wskazanego kontenera (filesystem) i ścieżki w ADLS Gen2."""
    if not local_path.exists():
        raise FileNotFoundError(f"Nie znaleziono pliku lokalnego: {local_path}")

    file_system_client = service_client.get_file_system_client(file_system=filesystem_name)
    file_client = file_system_client.get_file_client(remote_path)

    with open(local_path, "rb") as data:
        file_client.upload_data(data, overwrite=True)

    print(f"Wgrano: {local_path} -> {filesystem_name}/{remote_path}")


def main():
    filesystem_name = "bronze"

    service_client = get_datalake_service_client()

    files_to_upload = [
        (
            Path("data/processed/strava_activities.parquet"),
            "strava/activities/strava_activities.parquet",
        ),
        (
            Path("data/processed/strava_gear.parquet"),
            "strava/gear/strava_gear.parquet",
        ),
    ]

    for local_path, remote_path in files_to_upload:
        upload_file_to_adls(service_client, filesystem_name, local_path, remote_path)


if __name__ == "__main__":
    main()