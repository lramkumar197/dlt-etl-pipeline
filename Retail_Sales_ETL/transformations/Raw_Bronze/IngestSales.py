import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import DoubleType
cust_rules = {
    "rule1": "sale_id IS NOT NULL"
}

@dlt.expect_all_or_drop(cust_rules)
@dlt.table(name="sales_stg")
def customers_raw():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", "abfss://datalake@mydataramk.dfs.core.windows.net/metastore/sales/schemaLocation")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("cloudFiles.maxFilesPerTrigger", 1)
            .option("header", "true")
            .option("inferSchema", "true")
            .load("abfss://datalake@mydataramk.dfs.core.windows.net/metastore/sales/")
    )

# @dlt.view(name="sales_enr_view")
# def sales_enr_view():
#     return (
#         spark.readStream
#             .table("sales_raw")
#             .withColumn("unit_price", col("unit_price").cast(DoubleType())) \
#             .withColumn("final_price", col("final_price").cast(DoubleType()))
#             )
