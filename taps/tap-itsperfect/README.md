# tap-itsperfect

Read-only Singer tap for the ItsPerfect v3 API, built with `hotglue_singer_sdk`.

## Streams

| Stream | Endpoint | Primary key | Replication | Coverage |
| --- | --- | --- | --- | --- |
| `products` | `/api/v3/items?includes=colors,barcodes` | `id` | `last_update_timestamp` | Products and variants/barcodes |
| `stocks` | `/api/v3/stock` | `id` | `availability_timestamp` | Stock by item and warehouse |
| `stores` | `/api/v3/stores` | `id` | Full table | Store/location reference |
| `warehouses` | `/api/v3/warehouses` | `id` | Full table | Warehouse reference |
| `vendors` | `/api/v3/vendors` | `id` | Full table | Suppliers |
| `sales_orders` | `/api/v3/sales_orders` | `id` | `last_update_timestamp` | Legacy headers; unselected by default |
| `sales_order_lines` | `/api/v3/sales_orders/{id}/lines` | `sales_order_id,id` | Incremental parent-scoped | Legacy lines; unselected by default |
| `sales_orders_with_lines` | `/api/v3/sales_orders?includes=lines` | `id` | `last_update_timestamp` | Sent (`1`) and cancelled (`2`) orders with embedded lines; selected by default |
| `purchase_orders` | `/api/v3/purchase_orders` | `id` | `last_update_timestamp` | Legacy headers; unselected by default |
| `purchase_order_lines` | `/api/v3/purchase_orders/{id}/lines` | `purchase_order_id,id` | Incremental parent-scoped | Legacy purchase-order items; unselected by default |
| `purchase_orders_with_lines` | `/api/v3/purchase_orders?includes=lines` | `id` | `last_update_timestamp` | Purchase orders with embedded lines; selected by default |
| `puts` | `/api/v3/puts` | `id` | `last_update_timestamp` | Receipts/item deliveries |
| `put_lines` | `/api/v3/puts/{id}/lines` | `put_id,id` | Incremental parent-scoped | Receipt items |
| `puts_with_lines` | `/api/v3/puts?includes=lines` | `id` | `last_update_timestamp` | Goods receipts with embedded lines; opt-in |
| `qualities` | `/api/v3/qualities` | `id` | Full table | Product quality reference |
| `quality_compositions` | `/api/v3/qualities/{id}/composition` | `quality_id,id` | Parent-scoped | Quality composition records |

ItsPerfect documents page-number pagination through `X-Pagination-*` headers. The tap stops at the documented page count and fails on missing or non-progressing pagination. Authentication tokens are cached until shortly before expiry. Permanent 4xx responses are fatal; only network failures, 429, and documented transient 5xx responses are retried, with at most five attempts, exponential backoff with jitter capped at 60 seconds, and `Retry-After` bounded to 60 seconds.

The legacy and embedded sales, purchase and puts streams share their full provider header fields: Singer selects top-level fields from schema properties even when `additionalProperties` is true. Reference streams and legacy lines also declare the unused fields observed in live responses. Nested line fields and nested reference details are preserved, including fields not consumed by the ETL.

The `products` schema also declares every documented items response attribute, including the seven optional include arrays. Nested reference and include contents are preserved even when the ETL does not map them. Requests still use `includes=colors,barcodes`; declaring the other include arrays does not fetch them. Regenerate existing catalogs to select the expanded fields. A full synthetic product response is checked against the actual Singer `RECORD`, including all unused fields and nested values.

Product `gross_weight`, `nett_weight`, `length`, `width` and `height` accept numbers, numeric strings and nulls: the API can return decimal strings such as `"0.00"`. Extraction preserves their original values. The full product emission test also validates the record against its emitted Singer schema, as the CSV target does.

Product `production_period` accepts integers, strings and nulls: live responses can return `0` rather than the documented string. Its source value is preserved and covered by the same emitted-schema regression.

The vendors endpoint returns `vendor_id`; extraction preserves it and supplies the same value as `id` for existing ETL consumers. The quality composition endpoint can return a single object despite its documented array response. The tap emits that object once with its `quality_id` parent, still accepts paginated arrays, and rejects malformed JSON and error objects.

All streams and authentication share one [leaky-bucket request budget](https://itsperfect.stoplight.io/docs/itsperfect/xxwvu1j3kqriq-rate-limits). The tap reads `X-Bucket-Size`, `X-Marbles-In-Bucket`, and `X-Remaining-Requests`, consumes available capacity without a fixed pause, and restores one request slot every four seconds. Missing or malformed budget headers fall back to one request every four seconds. A 429 empties the local budget before retrying.

Incremental streams use inclusive resume filters, so boundary records may repeat rather than be missed. Bounded read-only API checks confirmed `last_update_timestamp` filtering for products, sales orders, purchase orders, and puts, plus `availability_timestamp` filtering for stocks. Purchase-order and receipt child lines are traversed for parents returned by their incremental parent stream.

Version 0.2.0 adds `sales_orders_with_lines`, containing a required `lines` array fetched with one request per order page rather than one extra request per order. An absent or malformed array fails the sync before that order advances state. Legacy `sales_orders` and `sales_order_lines` remain available but are unselected by default; an explicit input catalog may select them.

Regenerate the catalog before cutover: select `sales_orders_with_lines` and deselect both legacy sales streams. The SDK ETL reads `sales_orders_with_lines`. Its bookmark is separate from `sales_orders`; without a saved `sales_orders_with_lines` bookmark, extraction starts from `start_date`. Legacy bookmarks are not copied automatically.

`purchase_orders_with_lines` uses the documented [`includes=lines` purchase-order request](https://itsperfect.stoplight.io/docs/itsperfect/b7be0e7b4d950-list-purchase-orders), with the [purchase-line fields](https://itsperfect.stoplight.io/docs/itsperfect/e9c099855b7aa-list-purchase-orders-order-lines) embedded in each order. It shares the existing pagination, bucket pacing and bounded retries. Missing or malformed `lines` fails before advancing that order's state; an empty array is valid.

The SDK ETL reads `purchase_orders_with_lines`, flattens its lines once, and reuses them for purchase totals, line payloads and receipt lookups. Supplier references also come from the embedded-order stream. The new stream is selected by default; legacy `purchase_orders` and `purchase_order_lines` remain available but are unselected unless an explicit input catalog selects them. Regenerate the catalog before cutover: select `purchase_orders_with_lines` and deselect both legacy purchase streams. Its independent bookmark starts at `start_date` unless `purchase_orders_with_lines` already has saved state; legacy purchase bookmarks are not copied.

`puts_with_lines` uses the documented [`includes=lines` puts request](https://itsperfect.stoplight.io/docs/itsperfect/0a7892df79043-list-puts) with [put-line fields](https://itsperfect.stoplight.io/docs/itsperfect/d46d76b5a75a3-list-puts-put-lines). It fetches one request per page, shares the existing bucket pacing and retries, and requires a `lines` array before advancing a receipt's state; an empty array is valid. Nested line IDs remain scoped to their receipt, and source order references, variant references and quantity values are preserved.

The new receipt stream is unselected by default; `puts`, `put_lines` and the ETL's current receipt inputs are unchanged. Adapt the ETL before selecting `puts_with_lines` and deselecting both legacy receipt streams in a regenerated catalog. Its separate bookmark starts from `start_date` when no `puts_with_lines` bookmark exists; legacy `puts` state is not copied automatically. Puts can be `purchase_order`, `sales_return_order` or `transit_order`; extraction preserves all three rather than treating every receipt as a supplier delivery.

Products and stocks remain separate. The [items contract](https://itsperfect.stoplight.io/docs/itsperfect/afe1f027a5f23-list-items) lists `colors,barcodes,unit_costs,prices,webshops,pim,store_views` as supported includes, not stock. A bounded tenant-1503 check of `includes=colors,barcodes,stock` returned HTTP 400. No `products_with_stocks` stream is exposed; stock continues using its independent `availability_timestamp` cursor.

Stores, warehouses, vendors, and qualities remain full-table because their records expose no stable source cursor. The API does not document a separate product BOM endpoint or deletion/change feed. Product status and active fields are emitted so downstream processing can handle disabled records.

## Local use

```bash
python3.10 -m venv .venv
.venv/bin/pip install -e '.[test]'
cp config.json.example config.json
.venv/bin/tap-itsperfect --config config.json --discover > catalog.json
.venv/bin/pytest -q
```

`config.json`, Singer state, catalogs, and output are ignored. Never commit credentials.
