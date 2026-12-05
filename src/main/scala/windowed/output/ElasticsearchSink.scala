package windowed.output

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, concat_ws, date_format}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import windowed.config.SparkConfig

object ElasticsearchSink {

  def write(df: DataFrame): StreamingQuery = {
    val c = SparkConfig.conf
    val trigger = Trigger.ProcessingTime(c.getString("window.trigger-interval"))

    c.getString("sink.mode") match {

      case "console" =>
        df.writeStream
          .outputMode("append")
          .trigger(trigger)
          .foreachBatch { (batch: DataFrame, id: Long) =>
            if (!batch.isEmpty) {
              println(s"\n=== Batch $id: windows that just closed ===")
              batch.orderBy("window_start", "kind", "ingredient").show(false)
            }
          }
          .start()
      case "es" =>
        val withId = df.withColumn("doc_id", concat_ws("_",
          date_format(col("window_start"), "yyyyMMdd'T'HHmm"), col("ingredient"), col("kind")))

        withId.writeStream
          .outputMode("append")
          .format("es")
          .option("checkpointLocation", c.getString("sink.checkpoint-dir"))
          .option("es.nodes", c.getString("es.nodes"))
          .option("es.port", c.getString("es.port"))
          .option("es.nodes.wan.only", "true")
          .option("es.mapping.id", "doc_id")
          .option("es.mapping.exclude", "doc_id")
          .trigger(trigger)
          .start(c.getString("es.index-output"))

      case other =>
        throw new IllegalArgumentException(s"sink.mode must be console or es, got: $other")
    }
  }
}
