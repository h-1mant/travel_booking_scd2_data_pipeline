--get customer lifetime metrics
CREATE OR REPLACE VIEW travel_bookings.analytics.customer_360 AS 
SELECT 
  -- customer dimension attributes (current version only)
  dim.customer_sk,
  dim.customer_id,
  dim.customer_name,
  dim.email,
  dim.customer_address,

  --booking type for segmentation
  fact.booking_type,

  --Lifetime Customer Metrics
  SUM(fact.total_amount_paid) AS lifetime_amount, --total amount spent
  SUM(fact.total_quantity) AS lifetime_quantity
FROM
  travel_bookings.default.customer_dim dim
  INNER JOIN travel_bookings.default.bookings_fact fact
  ON fact.customer_sk <=> dim.customer_sk  
WHERE dim.is_current = TRUE
GROUP BY 
  dim.customer_sk,
  dim.customer_id,
  dim.customer_name,
  dim.email,
  dim.customer_address,
  fact.booking_type
  
