# Bike Sharing: End-to-End Big Data Pipeline

One connected pipeline that analyzes and predicts hourly bike rentals using **Spark SQL**, **Spark ML** and **Spark Structured Streaming**.

**Team:**
- Nouran Hisham, 42310264
- Salma Khaled, 42310335
- Alaa Mahmoud, 42310466

> **Note:** Task 4 (Apache Airflow) was cancelled for this course, so it is not part of the project.

## Dataset

[UCI Bike Sharing Dataset](https://archive.ics.uci.edu/dataset/275/bike+sharing+dataset), file `hour.csv`.

- Capital Bikeshare system, Washington D.C., 2011 to 2012.
- 17,379 rows. Each row is one hour.
- Columns: date, season, year, month, hour, holiday, weekday, working day, weather, temperature, feels-like temperature, humidity, wind speed, casual users, registered users.
- Target: `cnt` = number of bikes rented in that hour (`cnt = casual + registered`).

The notebook downloads the dataset automatically (from UCI, with a backup copy if UCI is down).

## Pipeline

```
hour.csv (raw)
   │
   ▼
Part 1  Spark SQL (batch)      quality checks → cleaning → transformation → SQL analysis
   │                            output: bike_cleaned/ (Parquet)
   ▼
Part 2  Spark ML               reads bike_cleaned/ → trains and compares models → saves the best pipeline
   │                            output: bike_model/ (PipelineModel)
   ▼
Part 3  Structured Streaming   new days arrive as files → bike_model/ predicts each hour
                                output: stream_output/ (Parquet) + live table, read back with Spark SQL
```

Each part reads the output of the part before it, so the three parts work as one pipeline.

## Part 1: Batch processing (Spark SQL)

**Data quality checks**

| Check | Result | What we did |
|---|---|---|
| Nulls | 0 in every column | nothing |
| Duplicates on the key (date, hour) | 0 | nothing |
| Missing hours | 165 hours missing on 76 days (17,379 rows instead of 17,544). Worst day: 29 Oct 2012 (Hurricane Sandy), only 1 hour recorded | kept as is, and taken into account when comparing daily totals |
| Invalid values (ranges, `cnt = casual + registered`) | all valid | nothing |
| Humidity = 0 | 22 hours, all on 10 Mar 2011 (sensor error) | replaced with the average humidity of the same month |
| Outliers in `cnt` (IQR) | 505 hours, almost all at rush hour on working days | kept, because they are real demand |
| Season codes | the old Readme says 1 = spring, but the months show 1 = Winter | used the UCI website labels: 1 Winter, 2 Spring, 3 Summer, 4 Fall |

**Transformations:** readable labels (`season_name`, `weather_desc`, `day_name`, `day_type`, `time_of_day`, `year`),
real units (`temp_c`, `feels_like_c`, `humidity_pct`, `wind_kmh`), new features (`is_peak_hour`, `casual_share`, `event_time`).
The clean data is saved as Parquet in `bike_cleaned/`.

**Main findings (8 SQL questions)**

- Busiest hours: 5 PM, 6 PM and 8 AM. Quietest: 4 AM.
- Working days have 2 commute peaks (8 AM and 5 PM). Weekends and holidays have one midday peak (12 to 2 PM).
- Summer has about twice the rentals of Winter.
- Light rain or snow cuts rentals by about 45% compared to clear weather.
- Rentals grow with temperature: about 49 per hour below 5°C and about 330 at 32°C and above.
- Casual users make 32% of rentals on days off, but only 13% on working days.
- Every month of 2012 is higher than the same month of 2011 (+41% to +157%).
- The quietest days are mostly days with missing hours, so a low total can mean missing data.

## Part 2: Machine learning (Spark ML)

- **Problem:** predict the rentals of each hour from time and weather, so bikes can be moved before demand comes.
- **Features:** season, year, month, hour, holiday, weekday, working day, weather, temp, atemp, humidity, wind speed.
  We do not use `casual` and `registered`, because together they equal the target.
- **Time-based split:** fit on 2011 + Jan to Apr 2012, validate on May to Aug 2012, test on Sep to Dec 2012.
  We choose the model on the validation set and use the test set only once.
- Every model is a Spark ML `Pipeline`. Linear regression uses one-hot encoding for the categorical columns.

**Validation results**

| Model | RMSE | MAE | R² |
|---|---|---|---|
| **GBT (100 iterations, depth 6)** | **79.3** | **57.2** | **0.870** |
| GBT (50 iterations, depth 5) | 90.0 | 64.5 | 0.832 |
| Random Forest (100 trees, depth 12) | 96.4 | 67.8 | 0.807 |
| Random Forest (100 trees, depth 8) | 121.2 | 83.6 | 0.696 |
| Linear Regression (one-hot) | 138.0 | 109.0 | 0.606 |

**Final model on the test set (Sep to Dec 2012):** GBT, RMSE 75.0, MAE 50.5, **R² 0.881** (the average hour has about 240 rentals).

The most important feature is the hour (about 59%), then temperature and working day. The biggest errors are on weekend afternoons.
The full pipeline is saved to `bike_model/`.

## Part 3: Real-time processing (Structured Streaming)

- Each day of the test period arrives as one CSV file in `stream_input/` (14 days).
- Spark reads one file per micro-batch (`maxFilesPerTrigger = 1`) and the saved pipeline predicts every hour.
- Real-time results:
  - per hour: actual vs predicted, saved to `stream_output/hourly`
  - per day: actual vs predicted, error %, busiest predicted hour, and an **alert** if the error is above 10%, saved to `stream_output/daily`
  - per 6-hour event-time window: live in-memory table `live_6h`
- Checkpoints in `checkpoints/` let Spark remember which files it already processed.
- At the end, Spark SQL reads the streaming results back: average daily error about 5%, 1 alert day (Sunday 9 Sep 2012, 14% error).

## Spark UI

Every job in the notebook has a name (`Part 1 - ...`, `Part 2 - train ...`, `Part 3 - ...`), so it is easy to find in the Jobs tab.
The notebook explains what each tab shows (Jobs, Stages, Tasks, Storage, SQL, Structured Streaming, Executors).
Screenshots are in the [`screenshots`](screenshots) folder.

## How to run

1. Open [Google Colab](https://colab.research.google.com/), choose **File > Open notebook > GitHub**, paste the link of this repository and open `Bike_Sharing_Big_Data_Project.ipynb`.
2. Click **Runtime > Run all** (internet is needed to install PySpark and download the data).
3. Wait until the last cell finishes (a few minutes; the time depends on the machine). The notebook runs from top to bottom with no extra setup.
4. Optional: to open the Spark UI, uncomment the ngrok cell near the end and paste a free ngrok token.

It also runs locally with Python 3, Java 17 or newer and `pip install -r requirements.txt`.

Tested with PySpark 4.0.5 (the notebook installs this version).

## Files

- `Bike_Sharing_Big_Data_Project.ipynb`: the full project (with outputs).
- `requirements.txt`: the Python packages needed to run the project locally.
- `screenshots/`: Spark UI screenshots.

Folders created when the notebook runs: `data/`, `bike_cleaned/`, `bike_model/`, `stream_input/`, `stream_output/`, `checkpoints/`.
