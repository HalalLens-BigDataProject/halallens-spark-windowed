# HalalLens Spark Windowed Processing

Spark Structured Streaming job (Query 2) of the HalalLens pipeline.

This job processes classified product records from Kafka, extracts flagged ingredients, and counts their occurrences in 5-minute event-time windows. The results are written to Elasticsearch for visualization in Kibana and further analysis using Spark Batch.

```text
products-classified-v5 (Kafka)
          |
          v
  ClassifiedSource
          |
          v
  WindowedAggregator
          |
          v
  ElasticsearchSink
          |
          v
flagged-ingredients-5m (Elasticsearch)
```

## Input: Kafka Topic `products-classified-v5`

The job supports two input modes:

- **Kafka:** Reads classified product records from the `products-classified-v5` topic.
- **File:** Reads JSON files for local testing.

The input records follow the V5 classified-product schema.

| Field | Type | Description |
|---|---|---|
| `barcode` | string | Product barcode. Kept as a string to preserve leading zeros. |
| `product_name` | string | Product name. |
| `status` | string | Overall product classification status. |
| `ingredients_halal` | array of string | Ingredients classified as halal. |
| `ingredients_haram` | array of string | Ingredients classified as haram. |
| `ingredients_suspect` | array of string | Ingredients classified as suspect (mushbooh). |
| `ingredients_unknown` | array of string | Ingredients not found in the knowledge base. |
| `ingredients_needs_verification` | array of string | Ingredients that require further verification. |
| `event_time` | timestamp | Event timestamp used for event-time window processing. |
| `request_id` | string or null | Request identifier, when available. |

### Example Input

```json
{
  "barcode": "0000111301201",
  "product_name": "Canola Harvest Original Vegetable Oil Spread Tub",
  "status": "mushbooh",
  "ingredients_halal": [],
  "ingredients_haram": [],
  "ingredients_suspect": ["en:e471"],
  "ingredients_unknown": ["en:vegetable-mono-and-diglycerides"],
  "ingredients_needs_verification": [],
  "event_time": "2026-12-05T10:03:21Z",
  "request_id": null
}
```

## Output: Elasticsearch Index `flagged-ingredients-5m`

The job produces one document per **(window, ingredient, kind)**.

Only flagged ingredient categories are included in the aggregation:

- `haram`
- `suspect`
- `unknown`
- `needs_verification`

| Field | Type | Description |
|---|---|---|
| `window_start` | date | Start of the 5-minute event-time window. |
| `window_end` | date | End of the 5-minute event-time window. |
| `ingredient` | keyword | Ingredient identifier, e.g. `en:e471`. |
| `kind` | keyword | Ingredient classification category. |
| `count` | long | Number of occurrences within the window. |

### Example Output

```json
{
  "window_start": "2026-12-05T10:00:00Z",
  "window_end": "2026-12-05T10:05:00Z",
  "ingredient": "en:e471",
  "kind": "suspect",
  "count": 2
}
```

### Document ID

Each Elasticsearch document receives a deterministic `doc_id` generated from:

```text
window_start + ingredient + kind
```

This allows the same window, ingredient, and category to be written using the same document ID instead of creating duplicate documents.

The `doc_id` is used as the Elasticsearch mapping ID and is excluded from the stored document fields.

## How It Works

1. **Read Classified Products:** `ClassifiedSource` reads JSON records either from the Kafka topic or from local JSON files, depending on `source.mode`.

2. **Parse the Input:** Kafka messages are parsed using the V5 schema defined in `Schemas.scala`.

3. **Extract Flagged Ingredients:** `WindowedAggregator` extracts ingredients from the four flagged ingredient arrays: `ingredients_haram`, `ingredients_suspect`, `ingredients_unknown`, and `ingredients_needs_verification`.

4. **Flatten and Explode:** The ingredient arrays are combined using `flatten`, then `explode_outer` converts them into individual rows. Each row contains an ingredient and its corresponding `kind`.

5. **Handle Empty Flagged Lists:** Products without flagged ingredients are represented using an internal heartbeat record (`__WINDOW_HEARTBEAT__`). This allows the event-time processing pipeline to continue receiving timestamps even when a product has no flagged ingredients.

6. **Apply Watermark:** A watermark is applied to `event_time` to handle late-arriving records and manage the state of the streaming aggregation.

7. **Windowed Aggregation:** Records are grouped by:
    - 5-minute event-time window.
    - Ingredient.
    - Ingredient category (`kind`).

   The job calculates the occurrence count for each group.

8. **Write Results:** `ElasticsearchSink` supports two output modes:
    - **Console:** Displays completed aggregation results for local testing.
    - **Elasticsearch:** Writes the results to the `flagged-ingredients-5m` index.

9. **Filter Heartbeat Records:** Internal heartbeat records are filtered out in the sink, so they are never displayed as actual ingredient results or written to Elasticsearch.

The streaming query uses **Append Output Mode**, so completed windows are emitted after the watermark advances beyond their end time, subject to the configured watermark delay.

## Configuration

Application settings are defined in:

```text
src/main/resources/application.conf
```

Important configuration properties:

| Property | Description |
|---|---|
| `source.mode` | Input mode: `kafka` or `file`. |
| `source.file-dir` | Directory containing JSON files when using File Source. |
| `source.max-files-per-trigger` | Maximum number of files processed per trigger. |
| `kafka.bootstrap-servers` | Kafka broker address. |
| `kafka.topic-input` | Input Kafka topic (`products-classified-v5`). |
| `kafka.starting-offsets` | Starting Kafka offsets for a new streaming query. |
| `window.duration` | Event-time window duration (5 minutes). |
| `window.watermark-delay` | Allowed late-arrival delay. |
| `window.trigger-interval` | Streaming trigger interval. |
| `sink.mode` | Output mode: `console` or `es`. |
| `sink.checkpoint-dir` | Streaming checkpoint directory. |
| `es.nodes` | Elasticsearch host. |
| `es.port` | Elasticsearch port. |
| `es.index-output` | Output Elasticsearch index. |

## Technologies

- Scala 2.13.18
- Apache Spark 3.4.4
- Spark Structured Streaming
- Apache Kafka
- Elasticsearch 8.13.4 Spark Connector
- Kibana
- SBT

## Project Structure

```text
src/main/scala/
├── windowed/
│   ├── WindowedApp.scala
│   ├── config/
│   │   └── SparkConfig.scala
│   ├── ingestion/
│   │   └── ClassifiedSource.scala
│   ├── processing/
│   │   ├── Schemas.scala
│   │   └── WindowedAggregator.scala
│   └── output/
│       └── ElasticsearchSink.scala

src/main/resources/
└── application.conf
```

## Running the Job

1. Make sure the required Kafka and Elasticsearch services are available.
2. Configure the Kafka broker, input topic, window settings, Elasticsearch connection, and checkpoint directory in `application.conf`.
3. Set the input and output modes:

```hocon
source {
  mode = "kafka"
}

sink {
  mode = "es"
}
```

4. Run the application:

```bash
sbt run
```

For local testing, use `source.mode = "file"` and `sink.mode = "console"`.

## Checkpointing

The streaming query uses a checkpoint directory to preserve its processing progress and state across restarts.

When changing the input source, Kafka topic, or query logic, use a separate checkpoint directory for the new query configuration.