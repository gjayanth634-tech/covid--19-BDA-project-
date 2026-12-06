import csv
import io
import math
import os
from datetime import datetime
from urllib.error import URLError
from urllib.request import urlopen

from pymongo import UpdateOne

import mongo.MongoUtils as MongoUtils


PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV_PATH = os.path.join(PROJECT_ROOT, "india_states.csv")
CSV_URL = (
    "https://raw.githubusercontent.com/imdevskp/"
    "covid-19-india-data/master/complete.csv"
)
MINIMUM_LATEST_STATE_ROWS = 35
REQUIRED_COLUMNS = {
    "Date",
    "Name of State / UT",
    "Latitude",
    "Longitude",
    "Total Confirmed cases",
    "Death",
    "Cured/Discharged/Migrated",
}


def parse_count(value, column_name):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        raise ValueError("Invalid {} value in India state CSV: {!r}".format(
            column_name, value
        ))


def parse_coordinate(value, column_name):
    try:
        coordinate = float(value)
    except (TypeError, ValueError):
        raise ValueError("Invalid {} coordinate in India state CSV: {!r}".format(
            column_name, value
        ))
    if not math.isfinite(coordinate):
        raise ValueError("Non-finite {} coordinate in India state CSV.".format(
            column_name
        ))
    return coordinate


def parse_latest_state_rows(source):
    reader = csv.DictReader(source)
    missing_columns = REQUIRED_COLUMNS.difference(reader.fieldnames or [])
    if missing_columns:
        raise ValueError("India state CSV is missing columns: {}".format(
            ", ".join(sorted(missing_columns))
        ))
    rows = list(reader)
    if not rows:
        raise ValueError("India state CSV has no data rows.")

    dated_rows = [
        (datetime.strptime(row["Date"].strip(), "%Y-%m-%d").date(), row)
        for row in rows
    ]
    latest_date = max(row_date for row_date, _ in dated_rows)
    latest_date_string = latest_date.isoformat()
    operations = []
    seen_states = set()

    for row_date, row in dated_rows:
        if row_date != latest_date:
            continue

        province_state = row["Name of State / UT"].strip()
        if not province_state:
            raise ValueError("India state CSV contains a blank state name for the latest date.")
        state_key = province_state.casefold()
        if state_key in seen_states:
            raise ValueError("India state CSV has duplicate latest-date rows for {}.".format(
                province_state
            ))
        seen_states.add(state_key)

        confirmed = parse_count(row["Total Confirmed cases"], "Total Confirmed cases")
        deaths = parse_count(row["Death"], "Death")
        recovered = parse_count(
            row["Cured/Discharged/Migrated"],
            "Cured/Discharged/Migrated",
        )
        document = {
            "country": "india",
            "province_state": province_state,
            "date": latest_date_string,
            "lat": parse_coordinate(row["Latitude"], "Latitude"),
            "long": parse_coordinate(row["Longitude"], "Longitude"),
            "confirmed": confirmed,
            "deaths": deaths,
            "recovered": recovered,
            "active": confirmed - deaths - recovered,
        }
        operations.append(UpdateOne(
            {"country": "india", "province_state": province_state},
            {"$set": document},
            upsert=True,
        ))

    if len(operations) < MINIMUM_LATEST_STATE_ROWS or "karnataka" not in seen_states:
        raise ValueError(
            "Latest date {} is incomplete: expected at least {} state/UT rows "
            "including Karnataka, found {}.".format(
                latest_date_string,
                MINIMUM_LATEST_STATE_ROWS,
                len(operations),
            )
        )

    return latest_date_string, operations


def load_latest_state_rows():
    try:
        with open(CSV_PATH, encoding="utf-8-sig", newline="") as source:
            return parse_latest_state_rows(source)
    except (OSError, ValueError, csv.Error) as local_error:
        try:
            with urlopen(CSV_URL, timeout=30) as response:
                csv_content = response.read().decode("utf-8-sig")
            latest_date, operations = parse_latest_state_rows(io.StringIO(csv_content))
            with open(CSV_PATH, "wb") as destination:
                destination.write(csv_content.encode("utf-8-sig"))
            return latest_date, operations
        except (OSError, URLError, UnicodeDecodeError, ValueError, csv.Error) as download_error:
            raise RuntimeError(
                "Local India state CSV is missing or incomplete ({}); unable to load "
                "a valid CSV from {}.".format(local_error, CSV_URL)
            ) from download_error


def main():
    latest_date, operations = load_latest_state_rows()
    mongo_client = MongoUtils.open_connection()
    try:
        result = mongo_client[MongoUtils.DB_NAME]["state_data"].bulk_write(
            operations,
            ordered=True,
        )
    finally:
        MongoUtils.close_connection(mongo_client)

    print(
        "Loaded {} India state records for {} ({} inserted, {} updated).".format(
            len(operations),
            latest_date,
            result.upserted_count,
            result.modified_count,
        )
    )


if __name__ == "__main__":
    main()
