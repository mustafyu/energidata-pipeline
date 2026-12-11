-- Example questions answered with the gold tables.
-- Run in the Databricks SQL editor or in a notebook SQL cell.
-- If you used a different catalog or schema in the notebooks, change the two lines below.
USE CATALOG workspace;
USE SCHEMA energidata;


-- 1. Which hours of the day are cheapest and most expensive on average?
SELECT local_hour, avg_price_nok_per_kwh, min_price_nok_per_kwh, max_price_nok_per_kwh
FROM gold_price_by_hour_of_day
ORDER BY avg_price_nok_per_kwh DESC;


-- 2. Are cold days more expensive? Correlation between daily average temperature and price
--    Close to -1 means colder days have higher prices, close to 0 means no linear relation.
SELECT ROUND(CORR(avg_temperature_c, avg_price_nok_per_kwh), 3) AS corr_temperature_price,
       COUNT(*)                                                 AS days
FROM gold_daily_price_weather;


-- 3. Average daily price by temperature band.
SELECT CASE
         WHEN avg_temperature_c < -5 THEN '1: below -5 °C'
         WHEN avg_temperature_c < 0  THEN '2: -5 to 0 °C'
         WHEN avg_temperature_c < 10 THEN '3: 0 to 10 °C'
         ELSE                             '4: 10 °C and above'
       END                                   AS temperature_band,
       COUNT(*)                              AS days,
       ROUND(AVG(avg_price_nok_per_kwh), 4)  AS avg_price_nok_per_kwh
FROM gold_daily_price_weather
GROUP BY 1
ORDER BY 1;


-- 4. The 10 most expensive hours, and the weather at the time.
SELECT price_rank, local_date, local_hour, price_nok_per_kwh, temperature_c, wind_speed_ms
FROM gold_most_expensive_hours
WHERE price_rank <= 10
ORDER BY price_rank;


-- 5. Monthly average price and temperature.
SELECT CAST(DATE_TRUNC('MONTH', local_date) AS DATE) AS month,
       ROUND(AVG(price_nok_per_kwh), 4)               AS avg_price_nok_per_kwh,
       ROUND(AVG(temperature_c), 1)                   AS avg_temperature_c
FROM gold_hourly
GROUP BY 1
ORDER BY 1;


-- 6. Weekdays versus weekends (DAYOFWEEK: 1 = Sunday, 7 = Saturday).
SELECT CASE WHEN DAYOFWEEK(local_date) IN (1, 7) THEN 'weekend' ELSE 'weekday' END AS day_type,
       ROUND(AVG(price_nok_per_kwh), 4)                                           AS avg_price_nok_per_kwh
FROM gold_hourly
GROUP BY 1
ORDER BY 1;
