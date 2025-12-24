import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import DoubleType

cust_rules = {
    "rule1": "product_id IS NOT NULL"
}

@dlt.expect_all_or_drop(cust_rules)
@dlt.create_table(
    name="products_stg",
    comment="Raw customers data")
def customers_raw():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", "abfss://datalake@mydataramk.dfs.core.windows.net/metastore/products/schemaLocation")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("cloudFiles.maxFilesPerTrigger", 1)
            .option("header", "true")
            .option("inferSchema", "true")
            .load("abfss://datalake@mydataramk.dfs.core.windows.net/metastore/products/")
    )


# @dlt.view(name="products_enr_view")
# def products_enr_view():
#     return (
#         spark.readStream
#             .table("products_raw")
#             .withColumn("price", col("price").cast(DoubleType()))
#     )
