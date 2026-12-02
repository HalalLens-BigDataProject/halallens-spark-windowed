package windowed

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, to_timestamp}
import windowed.processing.WindowedAggregator

object LocalDemo {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("local-demo").master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val data = Seq(
      ("2026-12-05 10:03:21", Seq("en:e471"),            Seq("en:hazelnut-paste")),
      ("2026-12-05 10:04:10", Seq("en:e471", "en:e322"), Seq.empty[String]),
      ("2026-12-05 10:06:00", Seq("en:e120"),            Seq.empty[String]),
      ("2026-12-05 10:07:30", Seq("en:e471"),            Seq.empty[String])
    ).toDF("t", "ingredients_suspect", "ingredients_unknown")
      .withColumn("event_time", to_timestamp(col("t")))
      .drop("t")

    WindowedAggregator.aggregate(data, "5 minutes", "1 minute")
      .orderBy("window_start", "ingredient")
      .show(false)
  }
}