import csv
import math
import os
from collections import defaultdict
from datetime import datetime

from pymongo import UpdateOne

import mongo.MongoUtils as MongoUtils


PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
COVID_CSV_PATH = os.path.join(PROJECT_ROOT, "covid_19_clean_complete.csv")
US_REPORT_CSV_PATH = os.path.join(
    PROJECT_ROOT, "covid_19_us_daily_report_2020-07-27.csv"
)
US_REPORT_DATE = "2020-07-27"
COVID_REQUIRED_COLUMNS = {
    "Province/State",
    "Country/Region",
    "Lat",
    "Long",
    "Date",
    "Confirmed",
    "Deaths",
    "Recovered",
    "Active",
}
US_REPORT_REQUIRED_COLUMNS = {
    "Province_State",
    "Country_Region",
    "Lat",
    "Long_",
    "Confirmed",
    "Deaths",
    "Recovered",
    "Active",
}


def parse_count(value, column_name):
    try:
        return int(float(value or 0))
    except (TypeError, ValueError):
        raise ValueError("Invalid {} value in state CSV: {!r}".format(column_name, value))


def parse_coordinate(value, column_name):
    try:
        coordinate = float(value)
    except (TypeError, ValueError):
        raise ValueError(
            "Invalid {} coordinate in state CSV: {!r}".format(column_name, value)
        )
    if not math.isfinite(coordinate):
        raise ValueError("Non-finite {} coordinate in state CSV.".format(column_name))
    return coordinate


def load_latest_country_state_rows():
    with open(COVID_CSV_PATH, encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        missing_columns = COVID_REQUIRED_COLUMNS.difference(reader.fieldnames or [])
        if missing_columns:
            raise ValueError("COVID CSV is missing columns: {}".format(
                ", ".join(sorted(missing_columns))
            ))
        rows = list(reader)

    if not rows:
        raise ValueError("COVID CSV has no data rows.")

    latest_date = max(
        datetime.strptime(row["Date"], "%Y-%m-%d").date()
        for row in rows
    ).isoformat()
    documents = []
    seen = set()

    for row in rows:
        province_state = row["Province/State"].strip()
        if row["Date"] != latest_date or not province_state:
            continue

        country = row["Country/Region"].strip().casefold()
        key = (country, province_state.casefold())
        if not country:
            raise ValueError("COVID CSV contains a state row with no country.")
        if key in seen:
            raise ValueError("COVID CSV contains duplicate latest-date state rows.")
        seen.add(key)
        documents.append({
            "country": country,
            "province_state": province_state,
            "date": latest_date,
            "lat": parse_coordinate(row["Lat"], "Lat"),
            "long": parse_coordinate(row["Long"], "Long"),
            "confirmed": parse_count(row["Confirmed"], "Confirmed"),
            "deaths": parse_count(row["Deaths"], "Deaths"),
            "recovered": parse_count(row["Recovered"], "Recovered"),
            "active": parse_count(row["Active"], "Active"),
        })

    if not documents:
        raise ValueError("COVID CSV has no latest-date rows with a state or province.")
    return latest_date, documents


def load_us_state_rows(expected_date):
    if expected_date != US_REPORT_DATE:
        raise ValueError(
            "US report date {} does not match COVID CSV latest date {}.".format(
                US_REPORT_DATE, expected_date
            )
        )

    with open(US_REPORT_CSV_PATH, encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        missing_columns = US_REPORT_REQUIRED_COLUMNS.difference(reader.fieldnames or [])
        if missing_columns:
            raise ValueError("US report is missing columns: {}".format(
                ", ".join(sorted(missing_columns))
            ))
        rows = list(reader)

    if not rows:
        raise ValueError("US daily report has no data rows.")

    states = defaultdict(lambda: {
        "confirmed": 0,
        "deaths": 0,
        "recovered": 0,
        "active": 0,
        "latitudes": [],
        "longitudes": [],
    })
    for row in rows:
        if row["Country_Region"].strip().casefold() not in {
            "us", "united states", "united states of america"
        }:
            continue
        province_state = row["Province_State"].strip()
        if not province_state:
            continue
        if province_state.casefold() in {"diamond princess", "grand princess", "recovered"}:
            continue

        state = states[province_state]
        for field in ("Confirmed", "Deaths", "Recovered", "Active"):
            state[field.casefold()] += parse_count(row[field], field)

        try:
            latitude = parse_coordinate(row["Lat"], "Lat")
            longitude = parse_coordinate(row["Long_"], "Long")
        except ValueError:
            continue
        state["latitudes"].append(latitude)
        state["longitudes"].append(longitude)

    if not states:
        raise ValueError("US daily report has no state or territory rows.")

    documents = []
    for province_state, state in sorted(states.items()):
        if not state["latitudes"] or not state["longitudes"]:
            raise ValueError(
                "US daily report has no coordinates for {}.".format(province_state)
            )
        documents.append({
            "country": "us",
            "province_state": province_state,
            "date": expected_date,
            "lat": sum(state["latitudes"]) / len(state["latitudes"]),
            "long": sum(state["longitudes"]) / len(state["longitudes"]),
            "confirmed": state["confirmed"],
            "deaths": state["deaths"],
            "recovered": state["recovered"],
            "active": state["active"],
        })
    return documents


def load_state_documents():
    latest_date, documents = load_latest_country_state_rows()
    documents.extend(load_us_state_rows(latest_date))
    return latest_date, documents


def main():
    latest_date, documents = load_state_documents()
    operations = [
        UpdateOne(
            {
                "country": document["country"],
                "province_state": document["province_state"],
            },
            {"$set": document},
            upsert=True,
        )
        for document in documents
    ]

    mongo_client = MongoUtils.open_connection()
    try:
        result = mongo_client[MongoUtils.DB_NAME]["state_data"].bulk_write(
            operations,
            ordered=True,
        )
    finally:
        MongoUtils.close_connection(mongo_client)

    print(
        "Loaded {} state/province records for {} ({} inserted, {} updated).".format(
            len(documents),
            latest_date,
            result.upserted_count,
            result.modified_count,
        )
    )


if __name__ == "__main__":
    main()
