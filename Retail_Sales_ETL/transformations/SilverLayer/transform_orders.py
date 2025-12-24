import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dlt.view(
    name="orders_enriched_view"
    )
def orders_stg_transform():
    df=spark.readStream.table("orders_stg")\
        .withColumn("price", col("total_amount").cast(DoubleType()))
    return df

dlt.create_streaming_table(
    name="orders_enr"
    )

dlt.create_auto_cdc_flow(
    target = "orders_enr",
    source = "orders_enriched_view",
    keys = ["order_id"],
    sequence_by = "order_date",
    ignore_null_updates = False,
    apply_as_deletes = None,
    apply_as_truncates = None,
    column_list = None,
    except_column_list = None,
    stored_as_scd_type = 1,
    track_history_column_list = None,
    track_history_except_column_list = None
)