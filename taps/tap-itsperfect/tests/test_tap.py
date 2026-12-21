# pyright: reportArgumentType=false

import json
from pathlib import Path
from datetime import timedelta
from urllib.parse import parse_qs, urlparse
from urllib.parse import unquote
from unittest.mock import Mock, patch
from typing import cast

import pytest
import requests
from hotglue_etl_exceptions import InvalidCredentialsError
from hotglue_singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from jsonschema import validate
from tap_itsperfect.client import ItsPerfectStream
from tap_itsperfect.tap import TapItsPerfect


def config():
    return {
        "api_url": "https://example.itsperfect.it",
        "username": "user",
        "password": "password",
        "start_date": "2025-01-01T00:00:00Z",
        "page_size": 250,
    }


class Response:
    def __init__(self, status=200, payload=None, headers=None):
        self.status_code = status
        self._payload = payload
        self.headers = headers or {}

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


def stream(name="stocks") -> ItsPerfectStream:
    return cast(ItsPerfectStream, TapItsPerfect(config=config()).streams[name])


@pytest.fixture
def clock(monkeypatch):
    clock = {"now": 0.0, "sleeps": []}

    def sleep(seconds):
        clock["sleeps"].append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr("tap_itsperfect.client.time.monotonic", lambda: clock["now"])
    monkeypatch.setattr("tap_itsperfect.client.time.sleep", sleep)
    return clock


def test_discovery_contains_derived_streams_and_safe_replication():
    tap = TapItsPerfect(config=config())
    assert set(tap.streams) == {
        "products",
        "stocks",
        "stores",
        "warehouses",
        "vendors",
        "sales_orders",
        "sales_order_lines",
        "sales_orders_with_lines",
        "purchase_orders",
        "purchase_order_lines",
        "purchase_orders_with_lines",
        "puts",
        "put_lines",
        "puts_with_lines",
        "qualities",
        "quality_compositions",
    }
    assert not tap.streams["sales_orders"].selected
    assert not tap.streams["sales_order_lines"].selected
    assert tap.streams["sales_orders_with_lines"].selected
    assert not tap.streams["purchase_orders"].selected
    assert not tap.streams["purchase_order_lines"].selected
    assert tap.streams["purchase_orders_with_lines"].selected
    assert tap.streams["puts"].selected
    assert tap.streams["put_lines"].selected
    assert not tap.streams["puts_with_lines"].selected
    assert tap.alerting_level.name == "WARNING"
    assert {
        name: stream_instance.replication_key
        for name, stream_instance in tap.streams.items()
        if stream_instance.replication_key
    } == {
        "products": "last_update_timestamp",
        "stocks": "availability_timestamp",
        "sales_orders": "last_update_timestamp",
        "sales_orders_with_lines": "last_update_timestamp",
        "purchase_orders": "last_update_timestamp",
        "purchase_orders_with_lines": "last_update_timestamp",
        "puts": "last_update_timestamp",
        "puts_with_lines": "last_update_timestamp",
    }


def test_credentials_are_secret_in_discovery_schema():
    properties = TapItsPerfect.config_jsonschema["properties"]
    assert properties["username"]["secret"]
    assert properties["password"]["secret"]


def test_authentication_success_is_cached():
    response = Response(200, {"token": "token", "expires_in": 1800})
    with patch("tap_itsperfect.client.requests.post", return_value=response) as post:
        client = stream()
        assert client._access_token() == "token"
        assert client._access_token() == "token"
    assert post.call_count == 1
    assert post.call_args.kwargs["timeout"] == 60


@pytest.mark.parametrize(
    ("status", "error"),
    [(401, InvalidCredentialsError), (403, FatalAPIError), (400, FatalAPIError)],
)
def test_authentication_permanent_errors_are_not_retried(status, error):
    with patch(
        "tap_itsperfect.client.requests.post",
        return_value=Response(status, {"error": "redacted"}),
    ) as post:
        with pytest.raises(error):
            stream()._authenticate()
    assert post.call_count == 1


def test_authentication_rejects_malformed_success():
    with patch(
        "tap_itsperfect.client.requests.post",
        return_value=Response(200, ValueError("bad json")),
    ):
        with pytest.raises(FatalAPIError, match="malformed JSON"):
            stream()._authenticate()


def test_resource_401_refreshes_once(clock):
    client = stream()
    request = Mock(headers={"Authorization": "Bearer expired"})
    fresh_response = Response(200, [])
    with patch(
        "tap_itsperfect.client.RESTStream._request",
        side_effect=[InvalidCredentialsError("expired"), fresh_response],
    ) as send, patch.object(client, "_authenticate", return_value="fresh") as authenticate:
        assert client._request(request, None) is fresh_response
    assert send.call_count == 2
    authenticate.assert_called_once_with()
    assert request.headers["Authorization"] == "Bearer fresh"


def test_response_status_handling_and_retry_after_bound():
    client = stream()
    with patch("tap_itsperfect.client.time.sleep") as sleep:
        with pytest.raises(RetriableAPIError):
            client.validate_response(Response(429, [], {"Retry-After": "999"}))
    sleep.assert_called_once_with(60.0)

    with pytest.raises(InvalidCredentialsError):
        client.validate_response(Response(401, []))
    with pytest.raises(FatalAPIError):
        client.validate_response(Response(422, []))
    with pytest.raises(FatalAPIError, match="not found"):
        client.validate_response(Response(404, None))
    client.validate_response(Response(204, None))
    stream("purchase_order_lines").validate_response(Response(404, None))


def test_parse_response_handles_empty_and_malformed_responses():
    client = stream()
    assert list(client.parse_response(Response(204))) == []
    assert list(stream("purchase_order_lines").parse_response(Response(404))) == []
    with pytest.raises(FatalAPIError, match="not found"):
        list(client.parse_response(Response(404)))
    assert list(client.parse_response(Response(200, [{"id": 1}]))) == [{"id": 1}]
    with pytest.raises(FatalAPIError, match="malformed JSON"):
        list(client.parse_response(Response(200, json.JSONDecodeError("bad", "x", 0))))
    with pytest.raises(FatalAPIError, match="expected a list"):
        list(client.parse_response(Response(200, {"items": []})))


def test_pagination_first_continuation_final_and_empty_pages():
    client = stream()
    first = Response(
        200,
        [{"id": 1}],
        {
            "X-Pagination-Current-Page": "1",
            "X-Pagination-Page-Count": "3",
        },
    )
    middle = Response(
        200,
        [{"id": 2}],
        {
            "X-Pagination-Current-Page": "2",
            "X-Pagination-Page-Count": "3",
        },
    )
    final = Response(
        200,
        [{"id": 3}],
        {
            "X-Pagination-Current-Page": "3",
            "X-Pagination-Page-Count": "3",
        },
    )
    empty = Response(
        200,
        [],
        {
            "X-Pagination-Current-Page": "1",
            "X-Pagination-Page-Count": "0",
        },
    )
    assert client.get_next_page_token(first, None) == 2
    assert client.get_next_page_token(middle, 2) == 3
    assert client.get_next_page_token(final, 3) is None
    assert client.get_next_page_token(empty, None) is None


def test_pagination_rejects_missing_skipped_and_early_empty_pages():
    client = stream()
    with pytest.raises(FatalAPIError, match="pagination headers"):
        client.get_next_page_token(Response(200, [{"id": 1}]), None)
    with pytest.raises(FatalAPIError, match="returned page 3, expected 2"):
        client.get_next_page_token(
            Response(
                200,
                [{"id": 1}],
                {
                    "X-Pagination-Current-Page": "3",
                    "X-Pagination-Page-Count": "4",
                },
            ),
            2,
        )
    with pytest.raises(FatalAPIError, match="empty page before the final page"):
        client.get_next_page_token(
            Response(
                200,
                [],
                {
                    "X-Pagination-Current-Page": "2",
                    "X-Pagination-Page-Count": "3",
                },
            ),
            2,
        )


@pytest.mark.parametrize(
    ("name", "replication_key"),
    [
        ("products", "last_update_timestamp"),
        ("stocks", "availability_timestamp"),
        ("sales_orders", "last_update_timestamp"),
        ("sales_orders_with_lines", "last_update_timestamp"),
        ("purchase_orders", "last_update_timestamp"),
        ("purchase_orders_with_lines", "last_update_timestamp"),
        ("puts", "last_update_timestamp"),
        ("puts_with_lines", "last_update_timestamp"),
    ],
)
def test_incremental_params_resume_from_state_marker(name, replication_key):
    incremental_stream = stream(name)
    marker = "2026-01-02T03:04:05Z"
    with patch.object(
        incremental_stream,
        "get_starting_replication_key_value",
        return_value=marker,
    ):
        params = incremental_stream.get_url_params(None, 4)
    assert params == {
        "limit": 250,
        "page": 4,
        **{
            "products": {"includes": "colors,barcodes"},
            "sales_orders_with_lines": {"includes": "lines"},
            "purchase_orders_with_lines": {"includes": "lines"},
            "puts_with_lines": {"includes": "lines"},
        }.get(name, {}),
        f"{replication_key}>": marker,
    }
    with patch.object(
        incremental_stream,
        "get_starting_replication_key_value",
        return_value=marker,
    ), patch.object(incremental_stream, "_access_token", return_value="token"):
        request = incremental_stream.prepare_request(None, 4)
    assert request.url is not None
    assert f"{replication_key}>={marker}" in unquote(request.url)


def test_incremental_records_require_a_non_null_marker():
    for name, replication_key in {
        "products": "last_update_timestamp",
        "stocks": "availability_timestamp",
        "sales_orders": "last_update_timestamp",
        "sales_orders_with_lines": "last_update_timestamp",
        "purchase_orders": "last_update_timestamp",
        "purchase_orders_with_lines": "last_update_timestamp",
        "puts": "last_update_timestamp",
        "puts_with_lines": "last_update_timestamp",
    }.items():
        record = {"id": 1, replication_key: None}
        if name in {"sales_orders", "sales_orders_with_lines"}:
            record["status"] = 1
        with pytest.raises(FatalAPIError, match="omitted replication key"):
            stream(name).post_process(record)

    products = stream("products")
    record = {
        "id": 1,
        "status": 6,
        "type": 1,
        "composition": [],
        "sales_price": "0.00",
        "purchase_price": 1.5,
        "last_update_timestamp": "2026-01-02T03:04:05Z",
    }
    assert products.post_process(record) == record
    validate(record, products.schema)


def test_reference_status_codes_accept_live_integer_values():
    warehouse = {"id": 1, "warehouse": "Test", "active": 1}
    validate(warehouse, stream("warehouses").schema)
    validate({"id": 1, "active": 1}, stream("qualities").schema)


@pytest.mark.parametrize("name", ["sales_orders", "sales_orders_with_lines"])
def test_sales_orders_keep_only_completed_and_cancelled_records(name):
    orders = stream(name)
    sent = orders.post_process(
        {"id": 1, "status": "1", "last_update_timestamp": "2026-01-01", "lines": []}
    )
    cancelled = orders.post_process(
        {"id": 2, "status": 2, "last_update_timestamp": "2026-01-01", "lines": []}
    )
    assert sent is not None
    assert cancelled is not None
    assert cancelled["status"] == "2"
    validate(cancelled, orders.schema)
    assert orders.post_process({"id": 3, "status": "0"}) is None


@pytest.mark.parametrize("name", ["sales_orders_with_lines", "purchase_orders_with_lines"])
def test_orders_preserve_embedded_line_identity_and_quantities(name):
    orders = stream(name)
    row = orders.post_process({
        "id": 3,
        "status": 1,
        "quantity": "5.00",
        "last_update_timestamp": "2026-01-01",
        "lines": [{
            "id": 9, "item": {"id": 8}, "color": {"id": 2}, "size": {"id": 4},
            "barcode": "001234", "quantity": 3, "quantity_ordered": "3.00",
            "price_rcy": "12.50",
        }],
    })
    validate(row, orders.schema)
    if name == "sales_orders_with_lines":
        assert row["quantity"] == 5.0
    assert row["lines"][0] == {
        "id": 9, "item": {"id": 8}, "color": {"id": 2}, "size": {"id": 4},
        "barcode": "001234", "quantity": 3, "quantity_ordered": "3.00",
        "price_rcy": "12.50",
    }


@pytest.mark.parametrize("name", ["sales_orders_with_lines", "purchase_orders_with_lines", "puts_with_lines"])
@pytest.mark.parametrize("lines", [None, {}, "[]"])
def test_orders_reject_missing_or_malformed_embedded_lines(name, lines):
    orders = stream(name)
    with pytest.raises(FatalAPIError, match="requested lines array"):
        orders.post_process({
            "id": 3, "status": 1, "last_update_timestamp": "2026-01-01",
            "lines": lines,
        })
    with pytest.raises(FatalAPIError, match="requested lines array"):
        orders.post_process({"id": 3, "status": 1, "last_update_timestamp": "2026-01-01"})


@pytest.mark.parametrize("order_type", ["purchase_order", "sales_return_order", "transit_order"])
def test_puts_preserve_embedded_source_references_and_string_quantities(order_type):
    receipts = stream("puts_with_lines")
    lines = [{
        "id": 9, "order_id": "00042", "order_type": order_type,
        "sales_order_id": "00017", "item": {"id": 8},
        "color": {"id": 2}, "size": {"id": 4}, "barcode": "001234",
        "quantity": "3.00", "quantity_scanned": 2,
    }]
    row = receipts.post_process({
        "id": 3, "status": 2, "order_type": order_type, "quantity": "3.00",
        "last_update_timestamp": "2026-01-01", "lines": lines,
        "shipper_address": {"id": "", "name": "Synthetic warehouse"},
    })
    validate(row, receipts.schema)
    assert row["quantity"] == 3.0
    assert row["order_type"] == order_type
    assert row["lines"] == lines
    assert row["shipper_address"] == {"id": "", "name": "Synthetic warehouse"}


def test_purchase_and_put_lines_preserve_live_etl_fields():
    purchase_lines = stream("purchase_order_lines")
    assert "price_rcy" in purchase_lines.schema["properties"]
    assert "purchase_price" not in purchase_lines.schema["properties"]

    puts = stream("puts")
    parent_row = puts.post_process(
        {"id": 1, "quantity": "1.00", "last_update_timestamp": "2026-01-01"}
    )
    assert parent_row == {
        "id": 1,
        "quantity": 1.0,
        "last_update_timestamp": "2026-01-01",
    }

    put_lines = stream("put_lines")
    row = put_lines.post_process(
        {"id": 3, "order_id": 2, "quantity": "1.00"},
        {"put_id": 1},
    )
    assert row == {"id": 3, "order_id": 2, "quantity": 1.0, "put_id": 1}
    assert put_lines.schema["properties"]["order_id"] == {"type": "integer"}
    assert put_lines.schema["properties"]["quantity"] == {
        "type": ["number", "null"]
    }


def http_response(request, payload, status=200, page=1, pages=1, headers=None):
    response = requests.Response()
    response.status_code = status
    response.url = request.url
    response.request = request
    response.elapsed = timedelta(seconds=0.01)
    response._content = json.dumps(payload).encode()
    response.headers.update({
        "Content-Type": "application/json",
        "X-Pagination-Current-Page": str(page),
        "X-Pagination-Page-Count": str(pages),
        "X-Bucket-Size": "100",
        "X-Remaining-Requests": "99",
        **(headers or {}),
    })
    return response


def test_bucket_capacity_is_shared_between_streams(clock):
    tap = TapItsPerfect(config=config())
    stocks, products = tap.streams["stocks"], tap.streams["products"]
    stocks.validate_response(Response(headers={
        "X-Bucket-Size": "3", "X-Remaining-Requests": "2",
    }))
    stocks._wait_for_request_slot()
    products._wait_for_request_slot()
    assert clock["sleeps"] == []
    stocks._wait_for_request_slot()
    assert clock["sleeps"] == [4.0]


def test_bucket_marbles_partial_refill_and_capacity_bound(clock):
    client = stream()
    client.validate_response(Response(headers={
        "X-Bucket-Size": "2", "X-Marbles-In-Bucket": "2",
    }))
    clock["now"] += 2
    client._wait_for_request_slot()
    assert clock["sleeps"] == [2.0]
    clock["now"] += 40
    client._wait_for_request_slot()
    client._wait_for_request_slot()
    client._wait_for_request_slot()
    assert clock["sleeps"] == [2.0, 4.0]


@pytest.mark.parametrize("headers", [
    {},
    {"X-Remaining-Requests": "invalid"},
    {"X-Bucket-Size": "0", "X-Remaining-Requests": "10"},
    {"X-Bucket-Size": "10", "X-Remaining-Requests": "-1"},
])
def test_unknown_budget_headers_use_conservative_pacing(clock, headers):
    client = stream()
    client.validate_response(Response(headers=headers))
    client._wait_for_request_slot()
    assert clock["sleeps"] == [4.0]


def test_authentication_updates_the_shared_request_budget(clock):
    client = stream()
    with patch("tap_itsperfect.client.requests.post", return_value=Response(
        payload={"token": "synthetic-token"},
        headers={"X-Bucket-Size": "2", "X-Remaining-Requests": "1"},
    )):
        client._authenticate()
    client._wait_for_request_slot()
    assert clock["sleeps"] == []
    client._wait_for_request_slot()
    assert clock["sleeps"] == [4.0]


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_transient_responses_retry_the_same_sales_page(clock, monkeypatch, status):
    client = stream("sales_orders_with_lines")
    sent = []

    def send(request, **kwargs):
        sent.append(request)
        if len(sent) == 1:
            return http_response(request, [], status=status)
        return http_response(request, [{"id": 1, "lines": []}])

    monkeypatch.setattr("tap_itsperfect.client.random.uniform", lambda lower, upper: lower)
    with patch.object(client, "_access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=send,
    ):
        assert list(client.request_records(None)) == [{"id": 1, "lines": []}]
    assert len(sent) == 2
    assert sent[0].url == sent[1].url
    assert parse_qs(urlparse(sent[0].url).query)["includes"] == ["lines"]
    assert clock["sleeps"] == [4.0]


def test_429_honors_retry_after_and_stops_after_five_attempts(clock, monkeypatch):
    client = stream("sales_orders")
    monkeypatch.setattr("tap_itsperfect.client.random.uniform", lambda lower, upper: lower)
    sent_at = []

    def send(request, **kwargs):
        sent_at.append(clock["now"])
        return http_response(request, [], status=429, headers={"Retry-After": "12"})

    with patch.object(client, "_access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=send,
    ) as transport:
        with pytest.raises(RetriableAPIError):
            list(client.request_records(None))
    assert transport.call_count == 5
    intervals = [later - earlier for earlier, later in zip(sent_at, sent_at[1:])]
    assert all(12 <= interval <= 120 for interval in intervals)
    assert intervals[-1] > intervals[0]


@pytest.mark.parametrize("status", [400, 403, 422])
def test_permanent_resource_errors_are_not_retried(clock, status):
    client = stream("sales_orders")
    with patch.object(client, "_access_token", return_value="synthetic-token"), patch(
        "requests.Session.send",
        side_effect=lambda request, **kwargs: http_response(request, [], status=status),
    ) as transport:
        with pytest.raises(FatalAPIError):
            list(client.request_records(None))
    assert transport.call_count == 1


@pytest.mark.parametrize("name", ["sales_orders_with_lines", "purchase_orders_with_lines", "puts_with_lines"])
def test_order_sync_emits_nested_lines_paginates_and_resumes(clock, capsys, name):
    tap = tap_with_selection(name)
    orders = tap.streams[name]
    parent_name = name.removesuffix("_with_lines")
    sent = []
    pages = [
        {"id": 1, "status": 0 if parent_name == "purchase_orders" else 1,
         "last_update_timestamp": "2026-01-01T00:00:00Z",
         "remarks": "Synthetic note", "erp_user": {"id": 7, "name": "Synthetic user"},
         "subsidiary": {"id": 4, "subsidiary": "Synthetic subsidiary"},
         "lines": [{"id": 9, "item": {"id": 8}, "quantity_ordered": "2",
                    "quantity": 2, "price_rcy": "12.50"}]},
        {"id": 2, "status": 2, "last_update_timestamp": "2026-01-02T00:00:00Z",
         "lines": []},
    ]

    def send(request, **kwargs):
        sent.append(request)
        page = int(parse_qs(urlparse(request.url).query)["page"][0])
        return http_response(request, [pages[page - 1]], page=page, pages=2)

    with patch.object(orders, "_access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=send,
    ):
        tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    records = [message for message in messages if message["type"] == "RECORD"]
    assert [(message["stream"], message["record"]["id"]) for message in records] == [
        (name, 1), (name, 2),
    ]
    for field in ("remarks", "erp_user", "subsidiary"):
        assert records[0]["record"][field] == pages[0][field]
    assert records[0]["record"]["lines"][0]["item"]["id"] == 8
    assert records[0]["record"]["lines"][0]["quantity_ordered"] == "2"
    assert records[0]["record"]["lines"][0]["quantity"] == 2
    assert records[1]["record"]["lines"] == []
    assert len(sent) == 2
    assert all(urlparse(request.url).path == f"/api/v3/{parent_name}" for request in sent)
    assert all(parse_qs(urlparse(request.url).query)["includes"] == ["lines"] for request in sent)
    assert parse_qs(urlparse(sent[0].url).query)["last_update_timestamp>"] == [config()["start_date"]]
    bookmark = tap.state["bookmarks"][name]["replication_key_value"]
    assert bookmark == "2026-01-02T00:00:00Z"

    resumed = TapItsPerfect(
        config=config(), state=json.loads(json.dumps(tap.state)), catalog=tap.catalog_dict,
    )
    resumed_orders = resumed.streams[name]
    with patch.object(resumed_orders, "_access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=lambda request, **kwargs: http_response(request, []),
    ) as transport:
        resumed.sync_all()
    params = parse_qs(urlparse(transport.call_args.args[0].url).query)
    assert params["last_update_timestamp>"] == [bookmark]
    assert resumed.state["bookmarks"][name]["replication_key_value"] == bookmark


@pytest.mark.parametrize("name", ["sales_orders_with_lines", "purchase_orders_with_lines", "puts_with_lines"])
def test_missing_embedded_lines_fail_without_advancing_state(clock, name):
    tap = tap_with_selection(name)
    orders = tap.streams[name]
    with patch.object(orders, "_access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=lambda request, **kwargs: http_response(
            request, [{"id": 1, "status": 1, "last_update_timestamp": "2026-01-01T00:00:00Z"}],
        ),
    ):
        with pytest.raises(FatalAPIError, match="requested lines array"):
            orders.sync()
    assert tap.state["bookmarks"][name].get("replication_key_value") is None


def tap_with_selection(*selected):
    catalog = TapItsPerfect(config=config()).catalog_dict
    for entry in catalog["streams"]:
        root = next(item for item in entry["metadata"] if item["breadcrumb"] == [])
        root["metadata"]["selected"] = entry["stream"] in selected
    return TapItsPerfect(config=config(), catalog=catalog)


@pytest.mark.parametrize(
    ("name", "parent_name", "parent_key"),
    [
        ("sales_order_lines", "sales_orders", "sales_order_id"),
        ("purchase_order_lines", "purchase_orders", "purchase_order_id"),
        ("put_lines", "puts", "put_id"),
    ],
)
def test_legacy_order_lines_can_be_selected_without_the_embedded_stream(
    clock, capsys, name, parent_name, parent_key,
):
    tap = tap_with_selection(name)
    sent = []

    def send(request, **kwargs):
        sent.append(request)
        if urlparse(request.url).path == f"/api/v3/{parent_name}":
            assert "includes" not in parse_qs(urlparse(request.url).query)
            return http_response(request, [{
                "id": 3, "status": 1, "last_update_timestamp": "2026-01-01T00:00:00Z",
            }])
        assert urlparse(request.url).path == f"/api/v3/{parent_name}/3/lines"
        quantity = 3 if parent_name == "sales_orders" else "3"
        return http_response(request, [{"id": 9, "item": {"id": 8}, "quantity": quantity}])

    with patch("tap_itsperfect.client.ItsPerfectStream._access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=send,
    ):
        tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    records = [message for message in messages if message["type"] == "RECORD"]
    assert [(message["stream"], message["record"][parent_key], message["record"]["id"])
            for message in records] == [(name, 3, 9)]
    assert records[0]["record"]["quantity"] == (3.0 if parent_name == "puts" else "3")
    assert len(sent) == 2
    assert tap.streams[name].selected
    assert not tap.streams[f"{parent_name}_with_lines"].selected


@pytest.mark.parametrize(
    ("measurement_value", "production_period"),
    [(0, 0), (0.25, 14), ("0.00", "0"), ("0.25", "14"), (None, None)],
)
def test_product_sync_retains_complete_documented_response(
    clock, capsys, measurement_value, production_period
):
    tap = tap_with_selection("products")
    products = tap.streams["products"]
    product = json.loads((Path(__file__).parent / "fixtures" / "product_full.json").read_text())
    for field in ("gross_weight", "nett_weight", "length", "width", "height"):
        product[field] = measurement_value
    product["production_period"] = production_period
    with patch.object(products, "_access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=lambda request, **kwargs: http_response(
            request, [product],
        ),
    ):
        tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    record = next(message["record"] for message in messages if message["type"] == "RECORD")
    schema = next(message["schema"] for message in messages if message["type"] == "SCHEMA")
    validate(record, schema)
    assert record == product


@pytest.mark.parametrize(
    ("name", "source", "expected"),
    [
        ("vendors", {"vendor_id": 9, "vendor": "Synthetic", "production_period": 0},
         {"vendor_id": 9, "id": 9, "vendor": "Synthetic", "production_period": 0}),
        ("stores", {"id": 9, "blocked_delivery": 0, "country": {"id": 1}},
         {"id": 9, "blocked_delivery": 0, "country": {"id": 1}}),
        ("warehouses", {"id": 9, "wms": 0, "check_rack": {"id": 1}},
         {"id": 9, "wms": 0, "check_rack": {"id": 1}}),
        ("qualities", {"id": 9, "sequence": 0, "item_number_generation_code": "Q"},
         {"id": 9, "sequence": 0, "item_number_generation_code": "Q"}),
        ("sales_orders",
         {"id": 9, "status": 1, "currency": {"id": 1}, "amount_rcy": "0.00",
          "last_update_timestamp": "2025-01-02T00:00:00Z"},
         {"id": 9, "status": "1", "currency": {"id": 1}, "amount_rcy": "0.00",
          "last_update_timestamp": "2025-01-02T00:00:00Z"}),
        ("purchase_orders",
         {"id": 9, "currency": {"id": 1}, "discount_rcy": "0.00",
          "last_update_timestamp": "2025-01-02T00:00:00Z"},
         {"id": 9, "currency": {"id": 1}, "discount_rcy": "0.00",
          "last_update_timestamp": "2025-01-02T00:00:00Z"}),
        ("puts",
         {"id": 9, "on_hold": 0, "remarks": "Synthetic", "receipt_proposal": {"id": 1},
          "last_update_timestamp": "2025-01-02T00:00:00Z"},
         {"id": 9, "on_hold": 0, "remarks": "Synthetic", "receipt_proposal": {"id": 1},
          "last_update_timestamp": "2025-01-02T00:00:00Z"}),
    ],
)
def test_reference_and_legacy_headers_preserve_unused_fields(
    clock, capsys, name, source, expected
):
    tap = tap_with_selection(name)
    with patch.object(tap.streams[name], "_access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=lambda request, **kwargs: http_response(request, [source]),
    ):
        tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    record = next(message["record"] for message in messages if message["type"] == "RECORD")
    schema = next(message["schema"] for message in messages if message["type"] == "SCHEMA")
    validate(record, schema)
    assert record == expected


@pytest.mark.parametrize(
    ("name", "parent", "parent_key", "fields"),
    [
        ("sales_order_lines", "sales_orders", "sales_order_id",
         {"delivery_block": {"id": 4}, "price_lcy": "0.00", "webshop_line_id": "ABC"}),
        ("purchase_order_lines", "purchase_orders", "purchase_order_id",
         {"materials_price": "0.00", "etd": "2025-01-02", "remarks": "Synthetic"}),
        ("put_lines", "puts", "put_id",
         {"order_type": "purchase_order", "sales_order_id": 7, "box": {"id": 4},
          "backorder": 0, "quantity_scanned": "0.00"}),
    ],
)
def test_legacy_child_lines_preserve_unused_fields(
    clock, capsys, name, parent, parent_key, fields
):
    tap = tap_with_selection(name)
    child = {"id": 9, **fields}

    def send(request, **kwargs):
        if urlparse(request.url).path.endswith("/lines"):
            return http_response(request, [child])
        return http_response(request, [{
            "id": 3, "status": 1, "last_update_timestamp": "2025-01-02T00:00:00Z",
        }])

    with patch("tap_itsperfect.client.ItsPerfectStream._access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=send,
    ):
        tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    record = next(message["record"] for message in messages if message["type"] == "RECORD")
    schema = next(message["schema"] for message in messages if message["type"] == "SCHEMA")
    validate(record, schema)
    assert record == {**child, parent_key: 3}


@pytest.mark.parametrize("as_list", [False, True])
def test_quality_composition_emits_object_or_list_with_parent_context(clock, capsys, as_list):
    tap = tap_with_selection("quality_compositions")
    composition = {"id": 9, "active": 1, "sequence": 0}

    def send(request, **kwargs):
        if urlparse(request.url).path.endswith("/composition"):
            return http_response(request, [composition] if as_list else composition)
        return http_response(request, [{"id": 3}])

    with patch("tap_itsperfect.client.ItsPerfectStream._access_token", return_value="synthetic-token"), patch(
        "requests.Session.send", side_effect=send,
    ):
        tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    record = next(message["record"] for message in messages if message["type"] == "RECORD")
    schema = next(message["schema"] for message in messages if message["type"] == "SCHEMA")
    validate(record, schema)
    assert record == {**composition, "quality_id": 3}


@pytest.mark.parametrize("payload", [{"error": "Synthetic source error"}, ValueError("bad JSON")])
def test_quality_composition_rejects_error_objects_and_malformed_json(payload):
    with pytest.raises(FatalAPIError):
        list(stream("quality_compositions").parse_response(Response(200, payload)))
    with pytest.raises(FatalAPIError):
        stream("quality_compositions").get_next_page_token(Response(200, payload), None)
