import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dlt.view(
    name="sales_enriched_view"
    )
def sales_stg_transform():
    df=spark.readStream.table("sales_stg")\
        .withColumn("unit_price", col("unit_price").cast(DoubleType())) \
        .withColumn("final_price", col("final_price").cast(DoubleType()))
    return df

dlt.create_streaming_table(
    name="sales_enr"
    )

dlt.create_auto_cdc_flow(
    target = "sales_enr",
    source = "sales_enriched_view",
    keys = ["sale_id"],
    sequence_by = "sales_timestamp",
    ignore_null_updates = False,
    apply_as_deletes = None,
    apply_as_truncates = None,
    column_list = None,
    except_column_list = None,
    stored_as_scd_type = 1,
    track_history_column_list = None,
    track_history_except_column_list = None
)