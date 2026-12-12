
package windowed

import windowed.config.SparkConfig
import windowed.ingestion.ClassifiedSource
import windowed.output.ElasticsearchSink
import windowed.processing.WindowedAggregator

object WindowedApp {

  def main(args: Array[String]): Unit = {

    val spark = SparkConfig.session()
    val c = SparkConfig.conf

    val products = ClassifiedSource.read(spark)

    val counts = WindowedAggregator.aggregate(
      products,
      c.getString("window.duration"),
      c.getString("window.watermark-delay")
    )

    ElasticsearchSink.write(counts).awaitTermination()
  }
}
