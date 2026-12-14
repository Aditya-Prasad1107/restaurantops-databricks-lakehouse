"""Build the gold sales summary dimension."""
from pyspark.sql.functions import *
from pyspark import pipelines as dp

@dp.materialized_view(
    name = "rws_dbxproject.`03_gold`.d_sales_summary",
   cluster_by=["order_date"],
   table_properties = {"quality" : "gold"}
)
def d_sales_summary():
    df_daily_agg = (
        spark.table("rws_dbxproject.`02_silver`.fact_orders")
        .groupBy("order_date")
        .agg(
            count("order_id").alias("total_orders"),
            sum(col("total_amount")).cast("decimal(12,2)").alias("total_revenue"),
            avg(col("total_amount")).cast("decimal(10,2)").alias("avg_order_value"),
            countDistinct("customer_id").alias("unique_customers"),
            countDistinct("restaurant_id").alias("unique_restaurants"),
            sum(when(col("order_type") == "dine_in", 1).otherwise(0)).alias("dine_in_orders"),
            sum(when(col("order_type") == "takeaway", 1).otherwise(0)).alias("takeaway_orders"),
            sum(when(col("order_type") == "delivery", 1).otherwise(0)).alias("delivery_orders"),
        )
        .select(
            "order_date",
            "total_orders",
            "total_revenue",
            "avg_order_value",
            "unique_customers",
            "unique_restaurants",
            "dine_in_orders",
            "takeaway_orders",
            "delivery_orders",)
        .orderBy("order_date")
    )

    return df_daily_agg
