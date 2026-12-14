-- SQL queries backing the AI/BI dashboards.
-- 1. Sentiment Trends Over Time (Review Insights Dashboard)
SELECT
  r.name AS restaurant_name,
  date(fr.review_timestamp) AS review_date,
  COUNT(DISTINCT CASE WHEN fr.sentiment = 'positive' THEN fr.order_id END) AS positive_review_ct,
  COUNT(DISTINCT CASE WHEN fr.sentiment = 'negative' THEN fr.order_id END) AS negative_review_ct,
  COUNT(DISTINCT CASE WHEN fr.sentiment = 'neutral'  THEN fr.order_id END) AS neutral_review_ct
FROM rws_dbxproject.`02_silver`.fact_reviews fr
JOIN restaurantops.`02_silver`.dim_restaurants r
  ON fr.restaurant_id = r.restaurant_id
GROUP BY 1, 2
ORDER BY 1, 2;

-- 2. Star Rating Distribution per Restaurant (UNPIVOT Wide -> Tall)
SELECT
  restaurant_name,
  rating_label,
  rating_count
FROM rws_dbxproject.`03_gold`.d_restaurant_reviews
UNPIVOT (
  rating_count FOR rating_label IN (
    rating_5_count AS `5 Star`,
    rating_4_count AS `4 Star`,
    rating_3_count AS `3 Star`,
    rating_2_count AS `2 Star`,
    rating_1_count AS `1 Star`
  )
);

-- 3. AI-Extracted Operational Issues per Restaurant (UNPIVOT)
SELECT
  restaurant_name,
  issue_type,
  issue_count
FROM (
  SELECT
    r.name AS restaurant_name,
    COUNT(DISTINCT CASE WHEN fr.issue_delivery = true     THEN fr.order_id END) AS ct_delivery,
    COUNT(DISTINCT CASE WHEN fr.issue_food_quality = true THEN fr.order_id END) AS ct_food_quality,
    COUNT(DISTINCT CASE WHEN fr.issue_pricing = true      THEN fr.order_id END) AS ct_pricing,
    COUNT(DISTINCT CASE WHEN fr.issue_portion_size = true THEN fr.order_id END) AS ct_portion_size
  FROM rws_dbxproject.`02_silver`.fact_reviews fr
  JOIN restaurantops.`02_silver`.dim_restaurants r
    ON fr.restaurant_id = r.restaurant_id
  GROUP BY 1
)
UNPIVOT (
  issue_count FOR issue_type IN (
    ct_delivery     AS `Delivery`,
    ct_food_quality AS `Food Quality`,
    ct_pricing      AS `Pricing`,
    ct_portion_size AS `Portion Size`
  )
);

-- 4. Dynamic Positive / Negative Customer Review Feed
SELECT
  r.name AS restaurant_name,
  fr.sentiment,
  fr.rating,
  fr.review_text,
  fr.review_timestamp
FROM rws_dbxproject.`02_silver`.fact_reviews fr
JOIN restaurantops.`02_silver`.dim_restaurants r
  ON fr.restaurant_id = r.restaurant_id
WHERE fr.sentiment IN ('positive', 'negative')
  AND fr.review_text IS NOT NULL
ORDER BY fr.review_timestamp DESC;
