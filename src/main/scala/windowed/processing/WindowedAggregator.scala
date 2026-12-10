package windowed.processing

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, explode_outer, lit, window}

object WindowedAggregator {

  def aggregate(products: DataFrame, windowDuration: String, watermarkDelay: String): DataFrame = {

    // one row per suspect ingredient
    // explode_outer keeps products with an empty list (as a row with null ingredient),
    // so the watermark still sees their event_time and keeps moving forward
    val suspect = products
      .select(col("event_time"), explode_outer(col("ingredients_suspect")).as("ingredient"))
      .withColumn("kind", lit("suspect"))

    // one row per unknown ingredient
    val unknown = products
      .select(col("event_time"), explode_outer(col("ingredients_unknown")).as("ingredient"))
      .withColumn("kind", lit("unknown"))
    // one row per haram ingredient
    val haram = products
      .select(col("event_time"), explode_outer(col("ingredients_haram")).as("ingredient"))
      .withColumn("kind", lit("haram"))
    suspect.unionByName(unknown).unionByName(haram)
      .withWatermark("event_time", watermarkDelay)
      .filter(col("ingredient").isNotNull)          // drop the placeholder rows
      .groupBy(window(col("event_time"), windowDuration), col("ingredient"), col("kind"))
      .count()
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("ingredient"),
        col("kind"),
        col("count")
      )
  }
}
