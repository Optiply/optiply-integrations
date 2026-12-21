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
| `purchase_orders` | `/api/v3/purchase_orders` | `id` | `last_update_timestamp` | Purchase orders |
| `purchase_order_lines` | `/api/v3/purchase_orders/{id}/lines` | `purchase_order_id,id` | Incremental parent-scoped | Purchase-order items |
| `puts` | `/api/v3/puts` | `id` | `last_update_timestamp` | Receipts/item deliveries |
| `put_lines` | `/api/v3/puts/{id}/lines` | `put_id,id` | Incremental parent-scoped | Receipt items |
| `qualities` | `/api/v3/qualities` | `id` | Full table | Product quality reference |
| `quality_compositions` | `/api/v3/qualities/{id}/composition` | `quality_id,id` | Parent-scoped | Material compositions |

ItsPerfect documents page-number pagination through `X-Pagination-*` headers. The tap stops at the documented page count and fails on missing or non-progressing pagination. Authentication tokens are cached until shortly before expiry. Permanent 4xx responses are fatal; only network failures, 429, and documented transient 5xx responses are retried, with at most five attempts, exponential backoff with jitter capped at 60 seconds, and `Retry-After` bounded to 60 seconds.

All streams and authentication share one [leaky-bucket request budget](https://itsperfect.stoplight.io/docs/itsperfect/xxwvu1j3kqriq-rate-limits). The tap reads `X-Bucket-Size`, `X-Marbles-In-Bucket`, and `X-Remaining-Requests`, consumes available capacity without a fixed pause, and restores one request slot every four seconds. Missing or malformed budget headers fall back to one request every four seconds. A 429 empties the local budget before retrying.

Incremental streams use inclusive resume filters, so boundary records may repeat rather than be missed. Bounded read-only API checks confirmed `last_update_timestamp` filtering for products, sales orders, purchase orders, and puts, plus `availability_timestamp` filtering for stocks. Purchase-order and receipt child lines are traversed for parents returned by their incremental parent stream.

Version 0.2.0 adds `sales_orders_with_lines`, containing a required `lines` array fetched with one request per order page rather than one extra request per order. An absent or malformed array fails the sync before that order advances state. Legacy `sales_orders` and `sales_order_lines` remain available but are unselected by default; an explicit input catalog may select them.

Regenerate the catalog before cutover: select `sales_orders_with_lines` and deselect both legacy sales streams. The SDK ETL reads `sales_orders_with_lines`. Its bookmark is separate from `sales_orders`; without a saved `sales_orders_with_lines` bookmark, extraction starts from `start_date`. Legacy bookmarks are not copied automatically.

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
