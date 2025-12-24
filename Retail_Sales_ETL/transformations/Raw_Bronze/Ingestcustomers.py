import dlt
from pyspark.sql.functions import *

cust_rules = {
    "rule1": "customer_id IS NOT NULL"
}

@dlt.expect_all_or_drop(cust_rules)
@dlt.table(name="customers_stg")
def customers_raw():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", "abfss://datalake@mydataramk.dfs.core.windows.net/metastore/customers/schemaLocation")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("cloudFiles.maxFilesPerTrigger", 1)
            .option("header", "true")
            .option("inferSchema", "true")
            .load("abfss://datalake@mydataramk.dfs.core.windows.net/metastore/customers/")
    )

# @dlt.view(name="customers_enr_view")
# def customers_enr_view():
#     return (
#         spark.readStream
#             .table("customers_raw")
#             .withColumn("city", lower(col("city")))
           
#             )
