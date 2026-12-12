
package windowed.processing

import org.apache.spark.sql.types._

object Schemas {

  val classified: StructType = new StructType()
    .add("barcode", StringType)
    .add("product_name", StringType)
    .add("status", StringType)
    .add("ingredients_halal", ArrayType(StringType))
    .add("ingredients_haram", ArrayType(StringType))
    .add("ingredients_suspect", ArrayType(StringType))
    .add("ingredients_unknown", ArrayType(StringType))
    .add("ingredients_needs_verification", ArrayType(StringType))
    .add("event_time", TimestampType)
    .add("request_id", StringType)
}
