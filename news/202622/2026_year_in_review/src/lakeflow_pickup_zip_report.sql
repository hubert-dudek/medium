WITH eligible_trips AS (
  SELECT DATE(tpep_pickup_datetime) AS service_date, pickup_zip, fare_amount
  FROM samples.nyctaxi.trips
  WHERE tpep_pickup_datetime IS NOT NULL
    AND pickup_zip IS NOT NULL
    AND fare_amount > 0
),
report_date AS (
  SELECT CASE
    WHEN :report_day = 'latest' THEN (SELECT MAX(service_date) FROM eligible_trips)
    ELSE CAST(:report_day AS DATE)
  END AS service_date
)
SELECT
  trips.service_date,
  trips.pickup_zip,
  COUNT(*) AS trip_count,
  ROUND(SUM(trips.fare_amount), 2) AS total_fare_usd,
  ROUND(AVG(trips.fare_amount), 2) AS mean_fare_usd
FROM eligible_trips AS trips
JOIN report_date ON trips.service_date = report_date.service_date
GROUP BY trips.service_date, trips.pickup_zip
ORDER BY total_fare_usd DESC, trips.pickup_zip
LIMIT 10
