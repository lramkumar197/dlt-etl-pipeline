import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dlt.view(
    name="customers_enriched_view"
    )
def orders_stg_transform():
    df=spark.readStream.table("customers_stg")\
         .withColumn("city", lower(col("city")))
    return df

dlt.create_streaming_table(
    name="customers_enr"
    )

dlt.create_auto_cdc_flow(
    target = "customers_enr",
    source = "customers_enriched_view",
    keys = ["customer_id"],
    sequence_by = "created_date",
    ignore_null_updates = False,
    apply_as_deletes = None,
    apply_as_truncates = None,
    column_list = None,
    except_column_list = None,
    stored_as_scd_type = 1,
    track_history_column_list = None,
    track_history_except_column_list = None
)