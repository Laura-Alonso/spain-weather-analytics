# **spain-weather-analytics**

This project builds a weather data pipeline for Spain using:

- Open-Meteo API
- ClickHouse
- Python ingestion scripts
- dbt for transformation

The pipeline stores hourly weather observations and prepares them for analytics and forecasting.

---

## **Data Warehouse**

The project uses **ClickHouse** as the analytical database.

ClickHouse is accessed through **CH-UI**, which provides a lightweight interface for running SQL queries and managing tables.

Reasons for choosing ClickHouse:

- Columnar storage optimized for analytical workloads
- Very fast aggregation queries
- Suitable for time-series data
- Simple local deployment

---

## **Main Features**

* temperature_2m - Main temperature
* wind_speed_10m - Wind intensity
* wind_gust_10m - Extreme events
* surface_pressure - Pressure
* relative_humidity_2m - Humidity

---

## **Configuration**

* Historic: 2 years
* Ingestion: Hourly
* Cities:
    * Madrid
    * Barcelona
    * Alicante
    * Valladolid

---

## **Endpoint**

**Historical**: https://archive-api.open-meteo.com/v1/archive

Parameters:

* latitude
* longitude
* start_date
* end_date
* hourly
* timezone

---

## **Project Setup**

Follow these steps to initialize the project environment. The full guide, including the `.env` variables, is in [`docs/reproducibility.md`](docs/reproducibility.md).

### 1. Configure ClickHouse credentials

Create a `.env` file with the connection variables: `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` and `CLICKHOUSE_DATABASE`.

### 2. Create database schema

Run the scripts in `sql/schema/prod` in order (`000` creates the `weather` database). Use `sql/schema/dev` for a separate `weather_dev` database.

### 3. Insert seed data

Run the seed scripts in `sql/seeds`, in order.

---

## **Transformations and forecasting**

- **dbt** (`dbt/weather_project`): staging (`stg_`), intermediate (`int_`) and marts (`mart_weather_hourly`, `mart_weather_daily`) on top of the raw tables.
- **Forecasting** (`ml/`): LightGBM regression and classification models, trained with `train_experiment.py` and `train_production.py`, and used by `forecast_weather.py`.
