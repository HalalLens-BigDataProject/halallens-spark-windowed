
package windowed.processing

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object WindowedAggregator {

  private val HeartbeatIngredient = "__WINDOW_HEARTBEAT__"
  private val HeartbeatKind = "__HEARTBEAT__"

  def aggregate(
                 products: DataFrame,
                 windowDuration: String,
                 watermarkDelay: String
               ): DataFrame = {

    val flaggedIngredients = products
      .select(
        col("event_time"),
        explode_outer(
          flatten(
            array(
              transform(
                col("ingredients_haram"),
                ingredient => struct(
                  ingredient.as("ingredient"),
                  lit("haram").as("kind")
                )
              ),
              transform(
                col("ingredients_suspect"),
                ingredient => struct(
                  ingredient.as("ingredient"),
                  lit("suspect").as("kind")
                )
              ),
              transform(
                col("ingredients_unknown"),
                ingredient => struct(
                  ingredient.as("ingredient"),
                  lit("unknown").as("kind")
                )
              ),
              transform(
                col("ingredients_needs_verification"),
                ingredient => struct(
                  ingredient.as("ingredient"),
                  lit("needs_verification").as("kind")
                )
              )
            )
          )
        ).as("flagged")
      )
      .select(
        col("event_time"),
        coalesce(
          col("flagged.ingredient"),
          lit(HeartbeatIngredient)
        ).as("ingredient"),
        coalesce(
          col("flagged.kind"),
          lit(HeartbeatKind)
        ).as("kind")
      )

    flaggedIngredients
      .withWatermark("event_time", watermarkDelay)
      .groupBy(
        window(col("event_time"), windowDuration),
        col("ingredient"),
        col("kind")
      )
      .count()
      .select(
        col("ingredient"),
        col("kind"),
        col("count"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end")
      )
  }
}
