import atexit
import csv
import hmac
import os
import re
import secrets
import time
from datetime import datetime, timezone

from flask import Flask, flash, jsonify, redirect, render_template, request, session, url_for
from pymongo.errors import DuplicateKeyError, PyMongoError
from werkzeug.security import check_password_hash, generate_password_hash

import mongo.MongoUtils as MongoUtils


app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY") or secrets.token_bytes(32)
mongo_client = MongoUtils.open_connection()
atexit.register(MongoUtils.close_connection, mongo_client)
dataset_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                            "data", "covid19_full_filtered.csv")
PASSWORD_STRENGTH_WARNING = (
    "Keep a strong password (use 8+ chars, uppercase, lowercase, number, and symbol)"
)
US_STATE_COUNTRY_ALIASES = (
    "us",
    "u.s.",
    "usa",
    "united states",
    "united states of america",
)


def load_country_regions():
    if not os.path.isfile(dataset_path):
        return {}, None

    with open(dataset_path, encoding="utf-8", newline="") as dataset:
        reader = csv.DictReader(dataset)
        if not reader.fieldnames:
            return {}, 0

        has_regions = "who_region" in reader.fieldnames
        regions = {}
        raw_row_count = 0
        for row in reader:
            raw_row_count += 1
            if has_regions and row.get("country") and row.get("who_region"):
                regions[row["country"].strip().lower()] = row["who_region"].strip()
        return regions, raw_row_count


country_regions, raw_row_count = load_country_regions()


def is_strong_password(password):
    return all((
        len(password) >= 8,
        re.search(r"[A-Z]", password) is not None,
        re.search(r"[a-z]", password) is not None,
        re.search(r"[0-9]", password) is not None,
        re.search(r"[^A-Za-z0-9]", password) is not None,
    ))


def state_country_query(country):
    normalized_country = country.strip().casefold()
    aliases = (
        US_STATE_COUNTRY_ALIASES
        if normalized_country in US_STATE_COUNTRY_ALIASES
        else (normalized_country,)
    )
    return {
        "country": {
            "$in": [
                re.compile("^{}$".format(re.escape(alias)), re.IGNORECASE)
                for alias in aliases
            ]
        }
    }


def risk_level_for_case_fatality_rate(rate):
    if rate >= 5:
        return "High"
    if rate >= 2:
        return "Medium"
    return "Low"


def build_outbreak_watchlist(rows):
    risk_rank = {"High": 2, "Medium": 1, "Low": 0}
    countries = []
    for row in rows:
        average_daily_cases = float(row.get("new_cases_avg", 0) or 0)
        case_fatality_rate = float(row.get("case_fatality_rate", 0) or 0)
        risk_level = row.get("risk_level") or risk_level_for_case_fatality_rate(
            case_fatality_rate
        )
        countries.append({
            "country": row["country"],
            "summary": "Avg daily cases {:,.2f} · CFR {:.2f}%".format(
                average_daily_cases,
                case_fatality_rate,
            ),
            "average_daily_cases": average_daily_cases,
            "risk_level": risk_level,
        })

    return sorted(
        countries,
        key=lambda item: (
            -risk_rank.get(item["risk_level"], 0),
            -item["average_daily_cases"],
            item["country"].casefold(),
        ),
    )


@app.route("/login", methods=["GET", "POST"])
def login():
    error = None
    if request.method == "POST":
        username = request.form.get("username", "").strip().lower()
        password = request.form.get("password", "")
        authenticated = hmac.compare_digest(username, "admin") and hmac.compare_digest(password, "bda2026")
        if not authenticated:
            try:
                user = mongo_client[MongoUtils.DB_NAME]["users"].find_one(
                    {"username": username},
                    {"_id": 0, "password_hash": 1},
                )
            except PyMongoError:
                app.logger.exception("Unable to look up login credentials in MongoDB")
                return render_template(
                    "login.html",
                    error="Could not sign in using local MongoDB. Check that MongoDB is running.",
                ), 503
            password_hash = user.get("password_hash") if user else None
            authenticated = isinstance(password_hash, str) and check_password_hash(password_hash, password)

        if authenticated:
            session.clear()
            session["authenticated"] = True
            return redirect(url_for("query0_results"))
        error = "Invalid username or password."
    return render_template("login.html", error=error)


@app.route("/register", methods=["GET", "POST"])
def register():
    error = None
    status_code = 200
    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        username = request.form.get("username", "").strip().lower()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        if not all((full_name, username, email, password, confirm_password)):
            error = "Please complete all fields."
            status_code = 400
        elif not is_strong_password(password):
            error = PASSWORD_STRENGTH_WARNING
            status_code = 400
        elif password != confirm_password:
            error = "Passwords do not match."
            status_code = 400
        else:
            users = mongo_client[MongoUtils.DB_NAME]["users"]
            try:
                users.create_index("username", unique=True)
                if users.find_one({"username": username}, {"_id": 1}):
                    error = "That username is already registered."
                    status_code = 409
                else:
                    users.insert_one({
                        "full_name": full_name,
                        "username": username,
                        "email": email,
                        "password_hash": generate_password_hash(password),
                        "created_at": datetime.now(timezone.utc),
                    })
            except DuplicateKeyError:
                error = "That username is already registered."
                status_code = 409
            except PyMongoError:
                app.logger.exception("Unable to create user account in MongoDB")
                return render_template(
                    "register.html",
                    error="Could not create an account using local MongoDB. Check that MongoDB is running.",
                ), 503

            if error is None:
                flash("Account created. You can now sign in.", "success")
                return redirect(url_for("login"))

    return render_template("register.html", error=error), status_code


@app.post("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))


@app.get("/api/states/<country>")
def country_states(country):
    if not session.get("authenticated"):
        return jsonify(error="Authentication required."), 401

    collection = mongo_client[MongoUtils.DB_NAME]["state_data"]
    try:
        states = list(collection.find(
            state_country_query(country),
            {
                "_id": 0,
                "country": 1,
                "province_state": 1,
                "date": 1,
                "lat": 1,
                "long": 1,
                "confirmed": 1,
                "deaths": 1,
                "recovered": 1,
                "active": 1,
            }
        ).sort("confirmed", -1))
    except PyMongoError:
        app.logger.exception("Unable to read state-level data from MongoDB")
        return jsonify(error="Could not read state-level data from local MongoDB."), 503

    return jsonify(states=states)


@app.get("/")
@app.get("/covid-analytics")
def query0_results():
    if not session.get("authenticated"):
        return redirect(url_for("login"))

    collection = mongo_client[MongoUtils.DB_NAME][MongoUtils.COLLECTIONS_NAMES[0]]

    query_started = time.perf_counter()
    try:
        rows = list(collection.find(
            {},
            {
                "_id": 0,
                "country": 1,
                "new_cases_avg": 1,
                "month": 1,
                "total_affected": 1,
                "total_died": 1,
                "total_survived": 1,
                "who_region": 1,
                "case_fatality_rate": 1,
                "recovery_rate": 1,
                "risk_level": 1,
            }
        ).sort("country", 1))
    except PyMongoError:
        query_time_ms = (time.perf_counter() - query_started) * 1000
        app.logger.exception("Unable to read Query 0 results from MongoDB")
        return render_template(
            "query0.html",
            rows=[],
            regions=[],
            region_mode="WHO Region",
            mongo_connected=False,
            raw_row_count=raw_row_count,
            summary_count=0,
            query_time_ms=query_time_ms,
            outbreak_watchlist=[],
            error="Could not read results from local MongoDB. Check that MongoDB is running.",
        ), 503
    query_time_ms = (time.perf_counter() - query_started) * 1000

    for row in rows:
        total_affected = row.get("total_affected", 0) or 0
        total_died = row.get("total_died", 0) or 0
        total_survived = row.get("total_survived", 0) or 0
        row["active_cases"] = max(total_affected - total_died - total_survived, 0)
        row["case_fatality_rate"] = total_died / total_affected * 100 if total_affected else 0.0
        row["recovery_rate"] = total_survived / total_affected * 100 if total_affected else 0.0
        row["risk_level"] = risk_level_for_case_fatality_rate(row["case_fatality_rate"])
        row["who_region"] = row.get("who_region") or country_regions.get(row["country"].lower(), "")

    region_mode = "WHO Region"
    if not rows or any(not row["who_region"] for row in rows):
        top_countries = {
            row["country"]
            for row in sorted(rows, key=lambda item: item.get("total_affected", 0), reverse=True)[:5]
        }
        for row in rows:
            row["who_region"] = "Top 5" if row["country"] in top_countries else "Rest of World"
        region_mode = "Country tier"

    regions = sorted({row["who_region"] for row in rows})
    outbreak_watchlist = build_outbreak_watchlist(rows)
    return render_template(
        "query0.html",
        rows=rows,
        regions=regions,
        region_mode=region_mode,
        mongo_connected=True,
        raw_row_count=raw_row_count,
        summary_count=len(rows),
        query_time_ms=query_time_ms,
        outbreak_watchlist=outbreak_watchlist,
        error=None,
    )


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, use_reloader=False)
