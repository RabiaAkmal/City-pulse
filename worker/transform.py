"""
All cleaning happens here: raw files in, clean rows out.
No database or queue code, so it is easy to test and explain.
"""
import csv
import io
import json
import logging
import math

# Values outside these ranges are treated as sensor or API errors.
LIMITS = {
    "temperature_c": (-90, 60),
    "relative_humidity": (0, 100),
    "wind_speed_kmh": (0, 450),
    "pm2_5": (0, 5000),
    "us_aqi": (0, 1000),
}


def to_number(value):
    """Convert to float; empty, invalid, NaN or infinite values become None."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def in_range(name, value):
    value = to_number(value)
    low, high = LIMITS[name]
    if value is not None and not low <= value <= high:
        logging.warning("Rejected %s=%s (outside %s to %s)", name, value, low, high)
        return None
    return value


def ms_to_kmh(value):
    value = to_number(value)
    return None if value is None else round(value * 3.6, 1)


def aqi_level(aqi):
    """US AQI category."""
    if aqi is None:
        return "Unavailable"
    for limit, level in (
        (50, "Good"),
        (100, "Moderate"),
        (150, "Unhealthy for Sensitive Groups"),
        (200, "Unhealthy"),
        (300, "Very Unhealthy"),
    ):
        if aqi <= limit:
            return level
    return "Hazardous"


def clean_indicator(code, name, indicator, indicator_name, year, value):
    """Return one clean row, or None if the record is not usable."""
    code = str(code or "").strip().upper()
    indicator = str(indicator or "").strip()
    year = to_number(year)
    value = to_number(value)

    if len(code) != 3 or not indicator or value is None:
        return None
    if year is None or not 1900 <= year <= 2100:
        return None

    return {
        "country_code": code,
        "country_name": str(name or code).strip(),
        "indicator_code": indicator,
        "indicator_name": str(indicator_name or indicator).strip(),
        "year": int(year),
        "value": value,
    }


def world_bank_rows(folder):
    for page in sorted(folder.glob("page_*.json")):
        for item in json.loads(page.read_text(encoding="utf-8"))[1] or []:
            country = item.get("country") or {}
            indicator = item.get("indicator") or {}
            yield clean_indicator(
                item.get("countryiso3code"), country.get("value"),
                indicator.get("id"), indicator.get("value"),
                item.get("date"), item.get("value"),
            )


def csv_rows(folder):
    text = (folder / "upload.csv").read_text(encoding="utf-8-sig")
    for row in csv.DictReader(io.StringIO(text)):
        yield clean_indicator(
            row.get("country_code"), row.get("country_name"),
            row.get("indicator_code"), row.get("indicator_name"),
            row.get("year"), row.get("value"),
        )


def transform_indicators(rows):
    """Drop unusable rows and duplicates. The last duplicate wins."""
    clean, skipped = {}, 0
    for row in rows:
        if row is None:
            skipped += 1
        else:
            clean[(row["country_code"], row["indicator_code"], row["year"])] = row

    if not clean:
        raise ValueError("Batch contains no valid records")

    logging.info("Cleaned %s rows, skipped %s empty or invalid", len(clean), skipped)
    return [clean[key] for key in sorted(clean)]


def transform_weather(folder, cities):
    """Join the weather and air-quality responses into one row per city."""
    weather = json.loads((folder / "weather.json").read_text(encoding="utf-8"))
    air = json.loads((folder / "air_quality.json").read_text(encoding="utf-8"))

    # Open-Meteo answers in the same order as the cities we asked for.
    if not len(weather) == len(air) == len(cities):
        raise ValueError("Open-Meteo returned a different number of cities")

    rows = []
    for city, w, a in zip(cities, weather, air):
        now, pollution = w.get("current") or {}, a.get("current") or {}
        if not now.get("time"):
            logging.warning("No observation time for %s, skipped", city["city"])
            continue

        aqi = in_range("us_aqi", pollution.get("us_aqi"))
        rows.append({
            **city,
            "temperature_c": in_range("temperature_c", now.get("temperature_2m")),
            "relative_humidity": in_range("relative_humidity", now.get("relative_humidity_2m")),
            "wind_speed_kmh": in_range("wind_speed_kmh", ms_to_kmh(now.get("wind_speed_10m"))),
            "pm2_5": in_range("pm2_5", pollution.get("pm2_5")),
            "us_aqi": aqi,
            "aqi_level": aqi_level(aqi),
            "observed_at": now["time"] + "+00:00",  # the API answers in GMT
        })

    if not rows:
        raise ValueError("Batch contains no valid records")
    return rows
