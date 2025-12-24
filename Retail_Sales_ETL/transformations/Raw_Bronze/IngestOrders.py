import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import DoubleType

cust_rules = {
    "rule1": "order_id IS NOT NULL"
}

@dlt.expect_all_or_drop(cust_rules)
@dlt.table(name="orders_stg")
def customers_raw():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", "abfss://datalake@mydataramk.dfs.core.windows.net/metastore/orders/schemaLocation")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("cloudFiles.maxFilesPerTrigger", 1)
            .option("header", "true")
            .option("inferSchema", "true")
            .load("abfss://datalake@mydataramk.dfs.core.windows.net/metastore/orders/")
    )

# @dlt.view(name="orders_enr_view")
# def orders_enr_view():
#     return (
#         spark.readStream
#             .table("orders_raw")
#             .withColumn("price", col("total_amount").cast(DoubleType()))
#     )