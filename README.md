# README #

In this project, the Big Data Processing tool, **Apache Spark**, is used to answer three queries on a [covid-19 dataset](https://www.kaggle.com/imdevskp/corona-virus-report?select=full_grouped.csv).   
Queries' output will be stored onto the well-known document No-SQL datastore, **MongoDB**. 

### Most Relevant APIs ###

* **PySpark**  
* **PyMongo**
* **Flask** (local Query 0 results page)


### How to Setup ###

    pip3 install -r requirements.txt

Use Python 3.8 with Java 8 or 11 for the pinned PySpark version.

MongoDB must be running locally on `127.0.0.1:27017`. The project connects to this
default address and writes results to the `BDMNT_DB` database.

The input dataset is not included in the repository. Place the prepared CSV at
`data/covid19_full_filtered.csv` with these columns: `country`, `date`,
`new_cases`, `new_deaths`, `new_recovered`, `confirmed`, `deaths`, and
`recovered`. Add the optional `who_region` column to enable WHO-region
filtering and summaries. Country values must be lowercase and dates must use
`YYYY-MM-DD`.
The cumulative columns are used to report each country's latest available
confirmed, death, and recovered totals; they are not summed across dates.

### How to Run ###

Run the command from the `src` directory so the relative dataset path resolves:

    python QueryTool.py -q [queryId] -m [month] -d [date] -c [country] -S [show dataset details] -h [help]

On Windows, set `JAVA_HOME` to the compatible JDK and `PYSPARK_PYTHON` to the
Python 3.8 interpreter used for the project environment before launching Spark.

To view saved Query 0 results, run `python webapp.py` from `src` and open
`http://localhost:5000`; create an account from the Register link or sign in with
`admin` / `bda2026` using Quick Demo Login. Registered accounts are stored in
`BDMNT_DB.users` with hashed passwords. The dashboard reads `BDMNT_DB.query0` without modifying it and shows KPI cards,
metric-ranked charts, country comparisons, a regional summary, and a searchable
country table with CSV export. The What-If simulator linearly projects 30 days
from current average daily new cases; its intervention scenario applies the
selected reduction strength. Treat these projections as illustrative, not as
epidemiological forecasts.

To load the companion India's state-level data, run
`python seed_india_states.py` from `src`. The importer uses
`india_states.csv` in the project root, downloading it from
<https://raw.githubusercontent.com/imdevskp/covid-19-india-data/master/complete.csv>
if the local file is missing or incomplete. It selects the latest date,
includes state coordinates, stores `country` as lowercase `india` to match
the application convention, and upserts only India records into
`BDMNT_DB.state_data`; it does not remove other countries. The country report
modal lets you search the returned state/province breakdown by name.

To load state/province data for the country report, place
`covid_19_clean_complete.csv` from
<https://raw.githubusercontent.com/imdevskp/covid_19_jhu_data_web_scrap_and_cleaning/master/covid_19_clean_complete.csv>
and `covid_19_us_daily_report_2020-07-27.csv` from
<https://raw.githubusercontent.com/CSSEGISandData/COVID-19/master/csse_covid_19_data/csse_covid_19_daily_reports/07-27-2020.csv>
in the project root, then run `python seed_covid_state_data.py` from `src`.
The first source has only a national US row, so the importer aggregates the
supplemental US county rows by state; US coordinates are approximate averages
of the county coordinates. It imports the latest dated non-empty
state/province rows for other countries and upserts them into
`BDMNT_DB.state_data` without removing the existing India records.

The telemetry bar reports raw dataset rows, country summaries, and the MongoDB
fetch duration measured with `time.perf_counter()`. The dismissible Outbreak
Watchlist displays all 187 countries in a dark, vertically scrollable grid,
sorted by risk level and average daily cases. Each country card opens its
Detailed Country Report.

Case fatality rate is deaths / confirmed cases; recovery rate is recovered /
confirmed cases. Risk badges use CFR thresholds: High at 5% or above, Medium
from 2% to below 5%, and Low below 2%. If `who_region` is unavailable, the
dashboard groups countries into Top 5 and Rest of World tiers.

Each run drops and recreates `BDMNT_DB` before storing its results. Do not point
the application at a database containing data you need to keep.

*	-q: it's the query identifier.
*	-m: it allows to specify the month.
*	-d: it allows to specify the date.
*	-c: it allows to specify the country.
*	-S: it shows dataset details.
*	-h: it prompts help menu.

### Supported Queries ###

#### Query #0 ####
For a given month (user input), for each country compute the average daily new
cases in that month and attach the latest available cumulative confirmed,
death, and recovered totals, case fatality and recovery rates, risk level, and
WHO region.

#### Query #1 ####
This query, for a given month (user input), for each country and for each day, compute:

* The fraction of new deaths in the next week and in the next two weeks.
* New cases in that day.

#### Query #2 ####
This query, for a given country (user input), until a date (user input), compute the fraction between cumulative recovered and new cases. 