package windowed.processing

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, explode, lit, window}

object WindowedAggregator {

  def aggregate(products: DataFrame, windowDuration: String, watermarkDelay: String): DataFrame = {

    val suspect = products
      .select(col("event_time"), explode(col("ingredients_suspect")).as("ingredient"))
      .withColumn("kind", lit("suspect"))

    val unknown = products
      .select(col("event_time"), explode(col("ingredients_unknown")).as("ingredient"))
      .withColumn("kind", lit("unknown"))

    suspect.unionByName(unknown)
      .withWatermark("event_time", watermarkDelay)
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