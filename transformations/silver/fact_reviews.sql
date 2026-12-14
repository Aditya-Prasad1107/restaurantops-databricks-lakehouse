-- Build the silver fact_reviews table.
CREATE OR REFRESH STREAMING TABLE fact_reviews (
  CONSTRAINT valid_sentiment EXPECT (sentiment IN ('positive', 'neutral', 'negative')) ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_rating EXPECT (rating >= 0) ON VIOLATION DROP ROW
)
COMMENT "Enriched customer reviews with AI sentiment and issue extraction"
TBLPROPERTIES ("qualifier" = "silver")
AS
SELECT 
  review_id,
  order_id,
  customer_id,
  restaurant_id,
  rating,
  review_text,
  clean_json AS analysis_json,
  LOWER(get_json_object(clean_json, '$.sentiment')) AS sentiment,
  CAST(get_json_object(clean_json, '$.issue_delivery') AS BOOLEAN) AS issue_delivery,
  get_json_object(clean_json, '$.issue_delivery_reason') AS issue_delivery_reason,
  CAST(get_json_object(clean_json, '$.issue_food_quality') AS BOOLEAN) AS issue_food_quality,
  get_json_object(clean_json, '$.issue_food_quality_reason') AS issue_food_quality_reason,
  CAST(get_json_object(clean_json, '$.issue_pricing') AS BOOLEAN) AS issue_pricing,
  get_json_object(clean_json, '$.issue_pricing_reason') AS issue_pricing_reason,
  CAST(get_json_object(clean_json, '$.issue_portion_size') AS BOOLEAN) AS issue_portion_size,
  get_json_object(clean_json, '$.issue_portion_size_reason') AS issue_portion_size_reason,
  CAST(review_timestamp AS TIMESTAMP) AS review_timestamp
FROM (
  SELECT
    *,
    TRIM(
      REGEXP_REPLACE(
        ai_query(
          'databricks-gpt-oss-20b',
          CONCAT(
            'Analyze the following review and return ONLY a valid raw JSON object (no markdown, no code blocks) with this exact structure: ',
            '{"sentiment": "<positive/neutral/negative>", ',
            '"issue_delivery": <true/false>, ',
            '"issue_delivery_reason": "<reason or empty string>", ',
            '"issue_food_quality": <true/false>, ',
            '"issue_food_quality_reason": "<reason or empty string>", ',
            '"issue_pricing": <true/false>, ',
            '"issue_pricing_reason": "<reason or empty string>", ',
            '"issue_portion_size": <true/false>, ',
            '"issue_portion_size_reason": "<reason or empty string>"}. ',
            'Rules: sentiment must be exactly one of: positive, neutral, negative. ',
            'Each issue field is true/false only. ',
            'Each reason field should contain a brief explanation if the issue is true, otherwise empty string. ',
            'Review text: ', COALESCE(review_text, '')
          )
        ),
        '^```json\\s*|\\s*```$',
        ''
      )
    ) AS clean_json
  FROM STREAM(restaurantops.`01_bronze`.reviews)
);
