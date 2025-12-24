import dlt
from pyspark.sql.functions import *
@dlt.table(name="business_sales_count")
def business_sales():
    df_fact=spark.read.table("fact_sales")
    df_dim_products=spark.read.table("dim_products")
    df_dim_orders=spark.read.table("dim_orders")
    df_dim_customers=spark.read.table("dim_customers")

    df_join=df_dim_orders.alias("o").join(df_dim_customers.alias("c"),df_dim_orders.customer_id==df_dim_customers.customer_id).select("o.order_id","o.order_date","o.order_status","o.payment_mode","c.customer_id","c.first_name","c.last_name","c.email")
    final_df=df_join.groupBy("order_status").agg(count(col("order_status")).alias("Status_count"))
    return final_df
    
   