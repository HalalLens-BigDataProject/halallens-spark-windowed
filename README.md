# halallens-spark-windowed

Spark Structured Streaming job (Query 2) of the HalalLens pipeline.
It counts suspect and unknown ingredients in 5-minute event-time windows
and writes the counts to Elasticsearch, where Kibana and Spark batch read them.

````
products-classified (Kafka)  ->  [ this job ]  ->  flagged-ingredients-5m (Elasticsearch)
````

## Input: Kafka topic `products-classified`

| Field | Type | Notes |
|---|---|---|
| `barcode` | string | Keep as string: barcodes start with zeros |
| `product_name` | string | |
| `status` | string | `halal`, `haram`, `mushbooh`, `verification_need` |
| `ingredients_suspect` | array of string | ingredients whose status is mushbooh |
| `ingredients_unknown` | array of string | ingredients not found in the knowledge base |
| `event_time` | string, ISO-8601 UTC | set by the producer, never modified downstream |
| `request_id` | string or null | only set for web-app scan requests |

````json
{
  "barcode": "0000111301201",
  "product_name": "Canola Harvest Original Vegetable Oil Spread Tub",
  "status": "mushbooh",
  "ingredients_suspect": ["en:e471"],
  "ingredients_unknown": ["en:vegetable-mono-and-diglycerides"],
  "event_time": "2026-12-05T10:03:21Z",
  "request_id": null
}
````

## Output: Elasticsearch index `flagged-ingredients-5m`

One document per (window, ingredient, kind).

| Field | Type | Notes |
|---|---|---|
| `window_start` | date | start of the 5-minute window |
| `window_end` | date | end of the window |
| `ingredient` | keyword | e.g. `en:e471` |
| `kind` | keyword | `suspect` or `unknown` |
| `count` | long | occurrences inside the window |

````json
{
  "window_start": "2026-12-05T10:00:00Z",
  "window_end": "2026-12-05T10:05:00Z",
  "ingredient": "en:e471",
  "kind": "suspect",
  "count": 2
}
````

Document `_id` = `window_start_ingredient_kind`, so rewriting a window never creates a duplicate.

## How it works

1. Read `products-classified` and parse the JSON; `event_time` becomes a timestamp.
2. Explode `ingredients_suspect` and `ingredients_unknown` into one row per ingredient,
   tagging each row with `kind`.
3. Apply a watermark on `event_time` (how late data may arrive).
4. Group by 5-minute window, ingredient and kind, and count.
5. Write in `append` mode: a window is emitted only after it closes and the
   watermark has passed it.

