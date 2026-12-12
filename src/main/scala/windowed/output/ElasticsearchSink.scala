
package windowed.output

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import windowed.config.SparkConfig

object ElasticsearchSink {

  private val HeartbeatIngredient = "__WINDOW_HEARTBEAT__"

  def write(df: DataFrame): StreamingQuery = {

    val c = SparkConfig.conf
    val trigger =
      Trigger.ProcessingTime(c.getString("window.trigger-interval"))

    c.getString("sink.mode") match {

      case "console" =>
        df.writeStream
          .outputMode("append")
          .trigger(trigger)
          .foreachBatch { (batch: DataFrame, id: Long) =>

            val visibleResults = batch
              .filter(
                col("ingredient") =!= HeartbeatIngredient
              )

            if (!visibleResults.isEmpty) {
              println(s"\n=== Batch $id: windows that just closed ===")

              visibleResults
                .orderBy("window_start", "kind", "ingredient")
                .show(false)
            }
          }
          .start()

      case "es" =>
        df.writeStream
          .outputMode("append")
          .trigger(trigger)
          .option(
            "checkpointLocation",
            c.getString("sink.checkpoint-dir")
          )
          .foreachBatch { (batch: DataFrame, id: Long) =>

            val visibleResults = batch
              .filter(
                col("ingredient") =!= HeartbeatIngredient
              )
              .withColumn(
                "doc_id",
                concat_ws(
                  "_",
                  date_format(
                    col("window_start"),
                    "yyyyMMdd'T'HHmm"
                  ),
                  col("ingredient"),
                  col("kind")
                )
              )

            if (!visibleResults.isEmpty) {
              visibleResults.write
                .format("es")
                .option("es.nodes", c.getString("es.nodes"))
                .option("es.port", c.getString("es.port"))
                .option("es.nodes.wan.only", "true")
                .option("es.mapping.id", "doc_id")
                .option("es.mapping.exclude", "doc_id")
                .mode("append")
                .save(c.getString("es.index-output"))
            }
          }
          .start()

      case other =>
        throw new IllegalArgumentException(
          s"sink.mode must be console or es, got: $other"
        )
    }
  }
}
