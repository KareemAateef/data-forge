"""
fetch_weather.py
----------------
يجيب بيانات الطقس من Open-Meteo API (مجاني - بدون API Key)
ويحفظها في /data/raw/weather.csv
"""

import requests
import pandas as pd
import os
from datetime import datetime, timedelta

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")
os.makedirs(OUTPUT_DIR, exist_ok=True)

# إحداثيات القاهرة
LATITUDE  = 30.0626
LONGITUDE = 31.2497

def fetch_weather(days_back: int = 30) -> pd.DataFrame:
    """يجيب بيانات الطقس لآخر N يوم"""

    end_date   = datetime.now().strftime("%Y-%m-%d")
    start_date = (datetime.now() - timedelta(days=days_back)).strftime("%Y-%m-%d")

    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude":  LATITUDE,
        "longitude": LONGITUDE,
        "start_date": start_date,
        "end_date":   end_date,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "windspeed_10m_max"
        ],
        "timezone": "Africa/Cairo"
    }

    print(f"🌤️  Fetching weather data from {start_date} to {end_date}...")
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()
    daily = data["daily"]

    df = pd.DataFrame({
        "sale_date":       daily["time"],
        "temp_max":        daily["temperature_2m_max"],
        "temp_min":        daily["temperature_2m_min"],
        "precipitation":   daily["precipitation_sum"],
        "wind_speed_max":  daily["windspeed_10m_max"],
    })

    df["temp_avg"] = ((df["temp_max"] + df["temp_min"]) / 2).round(1)

    return df


if __name__ == "__main__":
    try:
        weather_df = fetch_weather(days_back=30)
        output_path = os.path.join(OUTPUT_DIR, "weather.csv")
        weather_df.to_csv(output_path, index=False)
        print(f"✅ Weather data: {len(weather_df)} days → {output_path}")
        print(weather_df.head())
    except Exception as e:
        print(f"❌ Failed to fetch weather: {e}")
        raise
