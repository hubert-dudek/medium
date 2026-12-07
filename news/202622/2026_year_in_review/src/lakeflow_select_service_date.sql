WITH daily_trips AS (
  SELECT
    DATE(tpep_pickup_datetime) AS service_date,
    COUNT(*) AS trip_count
  FROM samples.nyctaxi.trips
  WHERE tpep_pickup_datetime IS NOT NULL
    AND pickup_zip IS NOT NULL
    AND fare_amount > 0
  GROUP BY DATE(tpep_pickup_datetime)
  HAVING COUNT(*) >= CAST(:minimum_trips AS BIGINT)
  ORDER BY service_date DESC
  LIMIT 1
)
SELECT
  CAST(MAX(service_date) AS STRING) AS service_date,
  COALESCE(MAX(trip_count), 0) AS trip_count
FROM daily_trips
