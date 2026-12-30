import os
import requests
from dotenv import load_dotenv
import pandas as pd
from pathlib import Path

load_dotenv()


def get_access_token() -> str:
    """Pobiera token autoryzacji z Stravy."""
    client_id = os.getenv("STRAVA_CLIENT_ID")
    client_secret = os.getenv("STRAVA_CLIENT_SECRET")
    refresh_token = os.getenv("STRAVA_REFRESH_TOKEN")

    if not all([client_id, client_secret, refresh_token]):
        raise ValueError("Brakuje zmiennych STRAVA_* w pliku .env!")

    url = "https://www.strava.com/oauth/token"
    payload = {
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "grant_type": "refresh_token",
    }

    response = requests.post(url, data=payload)
    response.raise_for_status()
    return response.json()["access_token"]


def get_activities(access_token: str) -> list:
    """Pobiera wszystkie aktywności ze Stravy z obsługą paginacji."""
    url = "https://www.strava.com/api/v3/athlete/activities"
    headers = {"Authorization": f"Bearer {access_token}"}

    all_activities = []
    page = 1
    per_page = 200

    while True:
        params = {"page": page, "per_page": per_page}
        response = requests.get(url, headers=headers, params=params)
        response.raise_for_status()

        data = response.json()
        if not data:
            break

        all_activities.extend(data)
        print(f"Pobrano stronę {page} ({len(data)} aktywności)...")
        page += 1

    return all_activities


def fetch_gear(access_token: str) -> pd.DataFrame:
    """Pobiera listę sprzętu (rowery i buty) z profilu zawodnika."""
    url = "https://www.strava.com/api/v3/athlete"
    headers = {"Authorization": f"Bearer {access_token}"}

    response = requests.get(url, headers=headers)
    response.raise_for_status()
    athlete_data = response.json()

    gear_list = []

    for bike in athlete_data.get("bikes", []):
        gear_list.append(
            {
                "gear_id": bike.get("id"),
                "gear_type": "bike",
                "name": bike.get("name"),
                "distance_m": bike.get("distance"),
                "is_primary": bike.get("primary"),
                "is_retired": bike.get("retired"),
            }
        )

    for shoe in athlete_data.get("shoes", []):
        gear_list.append(
            {
                "gear_id": shoe.get("id"),
                "gear_type": "shoe",
                "name": shoe.get("name"),
                "distance_m": shoe.get("distance"),
                "is_primary": shoe.get("primary"),
                "is_retired": shoe.get("retired"),
            }
        )

    return pd.DataFrame(gear_list)


def anonymize_and_transform(raw_activities: list[dict]) -> pd.DataFrame:
    """Wybiera wyłącznie bezpieczne kolumny analityczne i usuwa dane wrażliwe."""
    cleaned = []

    for act in raw_activities:
        cleaned.append(
            {
                "activity_id": act.get("id"),
                "start_date": act.get("start_date"),  # UTC
                "sport_type": act.get("sport_type"),
                "distance_m": act.get("distance"),
                "moving_time_s": act.get("moving_time"),
                "elapsed_time_s": act.get("elapsed_time"),
                "elevation_gain_m": act.get("total_elevation_gain"),
                "avg_speed_ms": act.get("average_speed"),
                "max_speed_ms": act.get("max_speed"),
                "avg_heart_rate": act.get("average_heartrate"),
                "max_heart_rate": act.get("max_heartrate"),
                "gear_id": act.get("gear_id"),
                "avg_cadence": act.get("average_cadence"),
                "kilojoules": act.get("kilojoules"),
            }
        )

    df = pd.DataFrame(cleaned)
    if not df.empty:
        df["start_date"] = pd.to_datetime(df["start_date"])
    return df


def main():
    Path("data/processed").mkdir(parents=True, exist_ok=True)

    access_token = get_access_token()
    print("Access token pobrany poprawnie.")

    raw_activities = get_activities(access_token)
    print(f"Liczba aktywności: {len(raw_activities)}")

    print(raw_activities[0].keys())
    df = anonymize_and_transform(raw_activities)

    output_path = Path("data/processed/strava_activities.parquet")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(output_path, index=False)

    print(f"Zapisano zanonimizowane dane do: {output_path}")
    print("\nTypy kolumn:")
    print(df.dtypes)
    print("\nPrzykładowe wiersze:")
    print(df.head(3))

    df_gear = fetch_gear(access_token)
    gear_output_path = Path("data/processed/strava_gear.parquet")
    df_gear.to_parquet(gear_output_path, index=False)

    print(f"\nPobrano sprzętu: {len(df_gear)}")
    print(f"Zapisano sprzęt do: {gear_output_path}")
    print(df_gear.head(5))


if __name__ == "__main__":
    main()
