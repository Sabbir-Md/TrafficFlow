
# TrafficFlow Data Products

## 1. traffic_features_v1

### Overview

`traffic_features_v1` is a Gold-layer data product created by the TrafficFlow batch-processing pipeline.

It combines cleaned traffic-volume observations with historical weather measurements and adds temporal and categorical features for downstream analytics, visualization, and machine-learning tasks.

### Dataset Information

| Property | Value |
|---|---|
| Product name | traffic_features_v1 |
| Version | 1.0 |
| Layer | Gold |
| Format | Apache Parquet |
| Input dataset | traffic_weather_joined |
| Output path | data/processed/gold/traffic_features_v1.parquet |
| Number of rows | 48,187 |
| Number of columns | 25 |

### Feature Definitions

| Feature | Description |
|---|---|
| hour | Hour extracted from the traffic timestamp (0–23) |
| day_of_week | Day of the week (Monday=0, Sunday=6) |
| day_name | Name of the weekday |
| month | Month extracted from the timestamp (1–12) |
| year | Year extracted from the timestamp |
| is_weekend | Indicates Saturday or Sunday |
| is_rush_hour | Indicates morning or evening rush-hour periods |
| traffic_level | Categorizes traffic volume as low, medium, or high |

### Business Rules

**Rush-hour classification**

- Morning: 07:00–09:00
- Evening: 16:00–19:00
- Other hours: Not classified as rush hour

**Traffic-level classification**

| Traffic volume | Category |
|---|---|
| 0–1,999 | Low |
| 2,000–4,000 | Medium |
| Above 4,000 | High |

### Source Columns

The product retains the original traffic and weather columns:

**Traffic fields**
- holiday
- temp
- rain_1h
- snow_1h
- clouds_all
- weather_main
- weather_description
- date_time
- traffic_volume

**Weather fields**
- temperature_c
- relative_humidity_pct
- precipitation_mm
- rain_mm
- snowfall_cm
- cloud_cover_pct
- wind_speed_kmh
- weather_code

Together with the eight engineered features, the product contains 25 columns.

### Generation

Run the feature-generation script from the project root:

```powershell
python -m src.batch.generate_features
```

The script reads the Silver-layer joined dataset and writes the Gold-layer Parquet product.

### Potential Use Cases

- Hourly and daily traffic analysis.
- Weekday versus weekend traffic comparisons.
- Rush-hour traffic analysis.
- Weather and traffic relationship analysis.
- Traffic-pattern visualization.
- Feature input for future traffic prediction models.

### Data Quality

- Input timestamps must be valid.
- Traffic volume must be finite, non-negative, and a whole number.
- The output preserves the number of input traffic records.
- Records are sorted chronologically.
