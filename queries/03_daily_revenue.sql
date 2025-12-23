CREATE TABLE IF NOT EXISTS travel_bookings.analytics.daily_revenue_by_type (
    business_date DATE,
    booking_type STRING,
    total_amount_paid DOUBLE,
    total_quantity BIGINT
) USING DELTA;

MERGE INTO travel_bookings.analytics.daily_revenue_by_type t
USING (
    SELECT 
        COALESCE(TRY_CAST(:arrival_date AS DATE), current_date()) AS business_date,
        booking_type,
        CAST(SUM(total_amount_paid) AS DOUBLE) AS total_amount_paid,
        CAST(SUM(total_quantity) AS BIGINT) AS total_quantity
    FROM travel_bookings.default.booking_fact
    WHERE arrival_date = COALESCE(TRY_CAST(:arrival_date AS DATE), current_date())
    GROUP BY booking_type
) src
ON tgt.business_date = src.business_date AND tgt.booking_type = src.booking_type
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *