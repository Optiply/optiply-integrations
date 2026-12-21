"""ItsPerfect stream definitions."""

# pyright: reportAssignmentType=false, reportIncompatibleMethodOverride=false

from __future__ import annotations

from typing import Any, ClassVar

from hotglue_singer_sdk.exceptions import FatalAPIError

from tap_itsperfect.client import ItsPerfectStream


def nullable(type_name: str) -> list[str]:
    return [type_name, "null"]


def object_schema(
    properties: dict[str, Any], required: list[str] | None = None
) -> dict[str, Any]:
    schema: dict[str, Any] = {
        "type": "object",
        "additionalProperties": True,
        "properties": properties,
    }
    if required:
        schema["required"] = required
    return schema


ID = {"type": "integer"}
STRING = {"type": "string"}
NULLABLE_ID = {"type": nullable("integer")}
NULLABLE_STRING = {"type": nullable("string")}
NULLABLE_NUMBER = {"type": nullable("number")}
NULLABLE_DECIMAL = {"type": ["number", "string", "null"]}
NULLABLE_CODE = {"type": ["integer", "string", "null"]}
REFERENCE = {
    "type": nullable("object"),
    "additionalProperties": True,
    "properties": {"id": NULLABLE_ID},
}


class ProductsStream(ItsPerfectStream):
    name = "products"
    path = "/items"
    primary_keys: ClassVar[list[str]] = list(("id",))
    replication_key = "last_update_timestamp"
    query_params: ClassVar[dict[str, Any]] = dict(includes="colors,barcodes")
    schema = object_schema(
        {
            "id": ID,
            "status": NULLABLE_CODE,
            "type": NULLABLE_CODE,
            "item_number": NULLABLE_STRING,
            "item_name": NULLABLE_STRING,
            "posting_group": REFERENCE,
            "vat_posting_group": REFERENCE,
            "inventory_group": REFERENCE,
            "cost_carrier": REFERENCE,
            "brand": REFERENCE,
            "item_group": REFERENCE,
            "sub_item_group": REFERENCE,
            "vendor": REFERENCE,
            "fit": REFERENCE,
            "target_group": REFERENCE,
            "designer": REFERENCE,
            "model": REFERENCE,
            "size_group": REFERENCE,
            "size_range": REFERENCE,
            "color_group": REFERENCE,
            "quality": REFERENCE,
            "composition": {
                "type": ["array", "string", "null"],
                "items": {},
            },
            "country_of_origin": REFERENCE,
            "season": REFERENCE,
            "delivery_block": REFERENCE,
            "collection": REFERENCE,
            "theme": REFERENCE,
            "active_in_point_of_sale": NULLABLE_CODE,
            "promotion_group": REFERENCE,
            "sales_price": NULLABLE_DECIMAL,
            "sales_list_price": NULLABLE_DECIMAL,
            "action_price": NULLABLE_DECIMAL,
            "outlet_price": NULLABLE_DECIMAL,
            "discount_percentage": NULLABLE_DECIMAL,
            "exchange_rate_date": NULLABLE_STRING,
            "cmt_price": NULLABLE_DECIMAL,
            "cmt_price_currency": REFERENCE,
            "purchase_price": NULLABLE_DECIMAL,
            "purchase_price_currency": REFERENCE,
            "direct_costs_rcy": NULLABLE_DECIMAL,
            "gross_weight": NULLABLE_DECIMAL,
            "nett_weight": NULLABLE_DECIMAL,
            "volumetric_weight": NULLABLE_STRING,
            "length": NULLABLE_DECIMAL,
            "width": NULLABLE_DECIMAL,
            "height": NULLABLE_DECIMAL,
            "hanging": NULLABLE_CODE,
            "tariff_number": NULLABLE_STRING,
            "hts_number": NULLABLE_STRING,
            "production_period": NULLABLE_CODE,
            "vendor_item_number": NULLABLE_STRING,
            "min_order_quantity_purchase": NULLABLE_DECIMAL,
            "min_order_quantity_sales": NULLABLE_DECIMAL,
            "return_percentage": NULLABLE_DECIMAL,
            "washing_instruction": REFERENCE,
            "washing_instructions": NULLABLE_STRING,
            "washing_instructions_remarks": NULLABLE_STRING,
            "video_platform": NULLABLE_STRING,
            "video_platform_code": NULLABLE_STRING,
            "latest_purchase_order_date": NULLABLE_STRING,
            "block_items_for_purchase": NULLABLE_CODE,
            "block_items_for_sales": NULLABLE_CODE,
            "block_items_for_delivery": NULLABLE_CODE,
            "block_items_for_returns": NULLABLE_CODE,
            "block_items_for_exchange": NULLABLE_CODE,
            "item_description": NULLABLE_STRING,
            "last_update_timestamp": STRING,
            "colors": {"type": nullable("array"), "items": {"type": "object"}},
            "barcodes": {"type": nullable("array"), "items": {"type": "object"}},
            "unit_costs": {"type": nullable("array"), "items": {"type": "object"}},
            "prices": {"type": nullable("array"), "items": {"type": "object"}},
            "webshops": {"type": nullable("array"), "items": {"type": "object"}},
            "pim": {"type": nullable("array"), "items": {"type": "object"}},
            "store_views": {"type": nullable("array"), "items": {"type": "object"}},
        },
        required=["id", "last_update_timestamp"],
    )


class StocksStream(ItsPerfectStream):
    name = "stocks"
    path = "/stock"
    primary_keys: ClassVar[list[str]] = list(("id",))
    replication_key = "availability_timestamp"
    schema = object_schema(
        {
            "id": ID,
            "warehouse": REFERENCE,
            "item": REFERENCE,
            "color": REFERENCE,
            "size": REFERENCE,
            "barcode": NULLABLE_STRING,
            "physical_stock": NULLABLE_STRING,
            "available_stock": NULLABLE_STRING,
            "economical_stock": NULLABLE_STRING,
            "virtual_stock_reservation": NULLABLE_STRING,
            "availability_timestamp": STRING,
        },
        required=["id", "availability_timestamp"],
    )


class StoresStream(ItsPerfectStream):
    name = "stores"
    path = "/stores"
    primary_keys: ClassVar[list[str]] = list(("id",))
    schema = object_schema(
        {
            "id": ID,
            "store": NULLABLE_STRING,
            "active": NULLABLE_CODE,
            "warehouse": REFERENCE,
            **dict.fromkeys((
                "sequence", "type", "outlet", "priority", "break_open_prepacks",
                "blocked_purchase", "blocked_delivery", "blocked_replenish",
                "blocked_redistribute_deliver", "blocked_redistribute_received",
            ), NULLABLE_CODE),
            **dict.fromkeys((
                "address2", "branche_number", "city", "email", "housenumber",
                "housenumber_extension", "iln", "language_cash_receipt", "phone",
                "postal_code", "remarks", "street",
            ), NULLABLE_STRING),
            **dict.fromkeys((
                "cost_center", "country", "dispatch_partner", "distribution_key",
                "price_group", "sticker_sheet", "store_group", "store_posting_group",
                "store_posting_group_vat", "store_promotion_group", "subsidiary",
            ), REFERENCE),
        }
    )


class WarehousesStream(ItsPerfectStream):
    name = "warehouses"
    path = "/warehouses"
    primary_keys: ClassVar[list[str]] = list(("id",))
    schema = object_schema(
        {
            "id": ID,
            "warehouse": NULLABLE_STRING,
            "active": NULLABLE_CODE,
            **dict.fromkeys((
                "exclude_in_requisition", "exclude_in_retail_stock", "one_stock",
                "retail_dropshipment", "retail_transit_order", "sequence",
                "stock_limitations", "virtual_priority", "wms",
            ), NULLABLE_CODE),
            **dict.fromkeys((
                "address2", "city", "county", "email", "housenumber",
                "housenumber_extension", "phone", "postal_code", "street",
            ), NULLABLE_STRING),
            **dict.fromkeys((
                "check_rack", "cost_center", "country", "processing_rack",
                "receipt_rack", "return_rack", "shipping_rack", "shortage_rack",
                "subsidiary", "virtual_warehouse",
            ), REFERENCE),
        }
    )


class VendorsStream(ItsPerfectStream):
    name = "vendors"
    path = "/vendors"
    primary_keys: ClassVar[list[str]] = list(("id",))
    schema = object_schema(
        {
            "id": ID,
            "vendor": NULLABLE_STRING,
            "active": NULLABLE_CODE,
            "currency": REFERENCE,
            "language": NULLABLE_STRING,
            "vendor_id": NULLABLE_ID,
            **dict.fromkeys((
                "edi_desadv", "edi_invrpt", "edi_orders", "edi_pricat", "edi_slsrpt",
                "production_period", "production_type", "shipment_period", "type",
            ), NULLABLE_CODE),
            **dict.fromkeys((
                "address2", "chamber_of_commerce_number", "city",
                "confirmation_contact_person", "confirmation_email", "county",
                "creditor_number", "dispatch_method", "email", "housenumber",
                "housenumber_extension", "iln_incoming", "iln_outgoing",
                "item_number_generation_code", "mid_number", "open_supply_number",
                "payment_terms", "phone", "postal_code", "remarks", "street",
                "vat_number", "website",
            ), NULLABLE_STRING),
            **dict.fromkeys((
                "cost_center", "cost_charge_template", "country", "delivery_condition",
                "edi_partner", "payment_method", "posting_group", "vat_posting_group",
            ), REFERENCE),
        }
    )

    def post_process(self, row: dict, context=None):
        # The API calls this vendor_id; existing stream consumers use id.
        if "vendor_id" in row:
            row["id"] = row["vendor_id"]
        return super().post_process(row, context)


class SalesOrdersStream(ItsPerfectStream):
    name = "sales_orders"
    path = "/sales_orders"
    primary_keys: ClassVar[list[str]] = list(("id",))
    replication_key = "last_update_timestamp"
    selected_by_default = False
    schema = object_schema(
        {
            "id": ID,
            "type": NULLABLE_CODE,
            "status": NULLABLE_STRING,
            "authorized": NULLABLE_CODE,
            "date": NULLABLE_STRING,
            "delivery_date": NULLABLE_STRING,
            "warehouse": REFERENCE,
            "store": REFERENCE,
            "customer": REFERENCE,
            "reference": NULLABLE_STRING,
            "quantity": NULLABLE_NUMBER,
            "date_cancelled": NULLABLE_STRING,
            "date_shipped": NULLABLE_STRING,
            "last_update_timestamp": STRING,
            **dict.fromkeys((
                "agent", "agent_user_account", "api", "brand", "canceled_by",
                "cash_register", "cash_register_opened", "contact_person", "country",
                "currency", "customer_discount_group", "customer_relation", "delivery_address",
                "delivery_condition", "dispatch_partner", "distributors_price_group", "erp_user",
                "exchange_return_id", "invoice_address", "invoice_country", "invoice_to",
                "local_currency", "marketplace", "marketplace_channel", "posting_group",
                "price_group", "season", "statistics_group", "store_employee", "store_sales_order",
                "subsidiary", "vat_posting_group", "webshop", "webshop_view", "workflow",
            ), REFERENCE),
            **dict.fromkeys((
                "avoid_automatic_pick", "b2b_b2c_order", "confirmation", "consignment",
                "crossdocking", "deadline_for_payment", "down_payment", "dropshipment",
                "invoice_via_post", "invoicing", "option_order", "pick_up", "reverse_charges",
                "webshop_connector_status",
            ), NULLABLE_CODE),
            **dict.fromkeys((
                "agent_commission", "amount_fcy", "amount_lcy", "amount_rcy", "direct_costs_rcy",
                "discount_fcy", "discount_lcy", "discount_percentage", "discount_rcy",
                "exchange_rate", "giftcard_fcy", "giftcard_lcy", "giftcard_rcy",
                "postage_costs_fcy", "postage_costs_lcy", "postage_costs_rcy",
                "postage_costs_vat_percentage", "reporting_exhange_rate",
                "shipping_costs_fcy", "shipping_costs_lcy", "shipping_costs_rcy",
                "shipping_costs_vat_percentage", "vat_amount_fcy", "vat_amount_lcy", "vat_amount_rcy",
            ), NULLABLE_DECIMAL),
            **dict.fromkeys((
                "creation_date", "delivery_time", "expected_delivery_date", "internal_remarks",
                "language", "marketplace_customer_number", "marketplace_order_id",
                "marketplace_order_number", "option_order_until_date", "payment_terms",
                "promised_delivery_date", "remarks", "webshop_ordernumber",
                "webshop_connector_date", "webshop_connector_error_message", "webshop_connector_reference",
            ), NULLABLE_STRING),
        },
        required=["id", "last_update_timestamp"],
    )

    def post_process(self, row: dict, context=None):
        status = str(row.get("status"))
        if status not in {"1", "2"}:
            return None
        row["status"] = status
        if row.get("quantity") is not None:
            row["quantity"] = float(row["quantity"])
        return super().post_process(row, context)

    def get_child_context(self, record: dict, context=None):
        return {"sales_order_id": record["id"]}


class SalesOrderLinesStream(ItsPerfectStream):
    name = "sales_order_lines"
    path = "/sales_orders/{sales_order_id}/lines"
    parent_stream_type = SalesOrdersStream
    primary_keys: ClassVar[list[str]] = list(("sales_order_id", "id"))
    selected_by_default = False
    schema = object_schema(
        {
            "sales_order_id": ID,
            "id": ID,
            "item": REFERENCE,
            "color": REFERENCE,
            "size": REFERENCE,
            "barcode": NULLABLE_STRING,
            "quantity": NULLABLE_STRING,
            "quantity_ordered": NULLABLE_STRING,
            "quantity_to_ship": NULLABLE_STRING,
            "quantity_shipped": NULLABLE_STRING,
            "quantity_returned": NULLABLE_STRING,
            "price_rcy": NULLABLE_STRING,
            "discount_percentage": NULLABLE_STRING,
            "delivery_date": NULLABLE_STRING,
            "delivery_block": REFERENCE,
            **dict.fromkeys((
                "action_price", "direct_costs_rcy", "outlet_price", "price_fcy",
                "price_lcy", "sales_list_price", "vat_amount_fcy", "vat_amount_lcy",
                "vat_amount_rcy", "vat_percentage",
            ), NULLABLE_DECIMAL),
            "remarks": NULLABLE_STRING,
            "webshop_line_id": NULLABLE_STRING,
        }
    )

    def post_process(self, row: dict, context=None):
        assert context is not None
        row["sales_order_id"] = context["sales_order_id"]
        if row.get("quantity") is not None:
            row["quantity"] = str(row["quantity"])
        return row


class SalesOrdersWithLinesStream(SalesOrdersStream):
    name = "sales_orders_with_lines"
    selected_by_default = True
    query_params: ClassVar[dict[str, Any]] = {"includes": "lines"}
    schema = object_schema(
        {
            **SalesOrdersStream.schema["properties"],
            "lines": {
                "type": "array",
                "items": object_schema(
                    {
                        **{
                            field: definition
                            for field, definition in SalesOrderLinesStream.schema["properties"].items()
                            if field != "sales_order_id"
                        },
                        **{
                            field: NULLABLE_DECIMAL
                            for field in (
                                "quantity", "quantity_ordered", "quantity_to_ship",
                                "quantity_shipped", "quantity_returned", "price_rcy",
                                "discount_percentage",
                            )
                        },
                    },
                    required=["id"],
                ),
            },
        },
        required=["id", "last_update_timestamp", "lines"],
    )

    def post_process(self, row: dict, context=None):
        row = super().post_process(row, context)
        if row is not None and not isinstance(row.get("lines"), list):
            raise FatalAPIError("ItsPerfect sales_orders_with_lines omitted the requested lines array.")
        return row


class PurchaseOrdersStream(ItsPerfectStream):
    name = "purchase_orders"
    path = "/purchase_orders"
    primary_keys: ClassVar[list[str]] = list(("id",))
    replication_key = "last_update_timestamp"
    selected_by_default = False
    schema = object_schema(
        {
            "id": ID,
            "type": NULLABLE_CODE,
            "status": NULLABLE_CODE,
            "authorized": NULLABLE_CODE,
            "vendor": REFERENCE,
            "warehouse": REFERENCE,
            "date": NULLABLE_STRING,
            "eta": NULLABLE_STRING,
            "expected_receipt_date": NULLABLE_STRING,
            "reference": NULLABLE_STRING,
            "last_update_timestamp": STRING,
            **dict.fromkeys((
                "billing_address", "blanket_order_contract", "canceled_by", "currency", "customer",
                "delivery_address", "delivery_condition", "erp_user", "local_currency", "logistic_vas",
                "payment_method", "posting_group", "season", "statistics_group", "subsidiary",
                "vat_posting_group",
            ), REFERENCE),
            **dict.fromkeys((
                "additional_receipt", "blanket_order", "confirmed_by_vendor", "crossdocking",
                "deadline_for_payment", "dispatch_method", "dropshipment", "reverse_charges",
                "sent_to_vendor",
            ), NULLABLE_CODE),
            **dict.fromkeys((
                "amount_fcy", "amount_lcy", "amount_rcy", "charge_percentage",
                "cost_charges_fcy", "cost_charges_lcy", "cost_charges_rcy",
                "discount_fcy", "discount_lcy", "discount_percentage", "discount_rcy",
                "exchange_rate", "postage_costs_fcy", "postage_costs_lcy", "postage_costs_rcy",
                "quantity", "reporting_exhange_rate", "shipping_costs_fcy", "shipping_costs_lcy",
                "shipping_costs_rcy", "vat_amount_rcy", "vat_value_fcy", "vat_value_lcy",
            ), NULLABLE_DECIMAL),
            **dict.fromkeys((
                "confirmed_date", "confirmed_name", "container", "creation_date", "date_cancelled",
                "date_ex_factory", "date_finish", "date_in_production", "dispatch_number",
                "eta_revised", "etd", "etd_revised", "ex_factory_revised", "exchange_rate_date",
                "finish_revised", "in_production_revised", "internal_remarks", "payment_terms",
                "remarks", "shipping_name",
            ), NULLABLE_STRING),
        },
        required=["id", "last_update_timestamp"],
    )

    def get_child_context(self, record: dict, context=None):
        return {"purchase_order_id": record["id"]}


class PurchaseOrderLinesStream(ItsPerfectStream):
    name = "purchase_order_lines"
    path = "/purchase_orders/{purchase_order_id}/lines"
    parent_stream_type = PurchaseOrdersStream
    primary_keys: ClassVar[list[str]] = list(("purchase_order_id", "id"))
    selected_by_default = False
    schema = object_schema(
        {
            "purchase_order_id": ID,
            "id": ID,
            "item": REFERENCE,
            "color": REFERENCE,
            "size": REFERENCE,
            "barcode": NULLABLE_STRING,
            "quantity": NULLABLE_STRING,
            "quantity_ordered": NULLABLE_STRING,
            "quantity_to_receive": NULLABLE_STRING,
            "quantity_received": NULLABLE_STRING,
            "price_rcy": NULLABLE_STRING,
            **dict.fromkeys((
                "materials_price", "price_lcy", "price_fcy", "vat_percentage",
                "vat_amount_rcy", "vat_amount_lcy", "vat_amount_fcy", "discount_percentage",
            ), NULLABLE_DECIMAL),
            **dict.fromkeys(("etd", "eta", "remarks"), NULLABLE_STRING),
        }
    )

    def post_process(self, row: dict, context=None):
        assert context is not None
        row["purchase_order_id"] = context["purchase_order_id"]
        return row


class PurchaseOrdersWithLinesStream(PurchaseOrdersStream):
    name = "purchase_orders_with_lines"
    selected_by_default = True
    query_params: ClassVar[dict[str, Any]] = {"includes": "lines"}
    schema = object_schema(
        {
            **PurchaseOrdersStream.schema["properties"],
            "lines": {
                "type": "array",
                "items": object_schema(
                    {
                        **{
                            field: definition
                            for field, definition in PurchaseOrderLinesStream.schema["properties"].items()
                            if field != "purchase_order_id"
                        },
                        **{
                            field: NULLABLE_DECIMAL
                            for field in (
                                "quantity", "quantity_ordered", "quantity_to_receive",
                                "quantity_received", "price_rcy",
                            )
                        },
                    },
                    required=["id"],
                ),
            },
        },
        required=["id", "last_update_timestamp", "lines"],
    )

    def post_process(self, row: dict, context=None):
        row = super().post_process(row, context)
        if not isinstance(row.get("lines"), list):
            raise FatalAPIError("ItsPerfect purchase_orders_with_lines omitted the requested lines array.")
        return row


class PutsStream(ItsPerfectStream):
    name = "puts"
    path = "/puts"
    primary_keys: ClassVar[list[str]] = list(("id",))
    replication_key = "last_update_timestamp"
    schema = object_schema(
        {
            "id": ID,
            "status": NULLABLE_CODE,
            "date": NULLABLE_STRING,
            "expected_receipt_date": NULLABLE_STRING,
            "date_received": NULLABLE_STRING,
            "order_type": NULLABLE_STRING,
            "warehouse": REFERENCE,
            "quantity": NULLABLE_NUMBER,
            "reference": NULLABLE_STRING,
            "last_update_timestamp": STRING,
            **dict.fromkeys((
                "country", "delivery_condition", "erp_user", "logistic_vas",
                "receipt_proposal", "subsidiary",
            ), REFERENCE),
            "shipper_address": {"type": nullable("object"), "additionalProperties": True},
            **dict.fromkeys((
                "authorized", "box_management", "dropshipment",
                "logistic_connector_status", "on_hold", "printed",
            ), NULLABLE_CODE),
            **dict.fromkeys((
                "internal_remarks", "logistic_connector_reference", "logistic_connector_sync_date",
                "receive_from", "remarks",
            ), NULLABLE_STRING),
        },
        required=["id", "last_update_timestamp"],
    )

    def post_process(self, row: dict, context=None):
        if row.get("quantity") is not None:
            row["quantity"] = float(row["quantity"])
        return super().post_process(row, context)

    def get_child_context(self, record: dict, context=None):
        return {"put_id": record["id"]}


class PutLinesStream(ItsPerfectStream):
    name = "put_lines"
    path = "/puts/{put_id}/lines"
    parent_stream_type = PutsStream
    primary_keys: ClassVar[list[str]] = list(("put_id", "id"))
    schema = object_schema(
        {
            "put_id": ID,
            "id": ID,
            "order_id": ID,
            "item": REFERENCE,
            "color": REFERENCE,
            "size": REFERENCE,
            "barcode": NULLABLE_STRING,
            "quantity": NULLABLE_NUMBER,
            "quantity_received": NULLABLE_STRING,
            "order_type": NULLABLE_STRING,
            "sales_order_id": NULLABLE_CODE,
            "box": REFERENCE,
            "backorder": NULLABLE_CODE,
            "quantity_scanned": NULLABLE_DECIMAL,
        }
    )

    def post_process(self, row: dict, context=None):
        assert context is not None
        row["put_id"] = context["put_id"]
        if row.get("quantity") is not None:
            row["quantity"] = float(row["quantity"])
        return row


class PutsWithLinesStream(PutsStream):
    name = "puts_with_lines"
    selected_by_default = False
    query_params: ClassVar[dict[str, Any]] = {"includes": "lines"}
    schema = object_schema(
        {
            **PutsStream.schema["properties"],
            "lines": {
                "type": "array",
                "items": object_schema(
                    {
                        **{
                            field: definition
                            for field, definition in PutLinesStream.schema["properties"].items()
                            if field != "put_id"
                        },
                        "order_id": NULLABLE_CODE,
                        "order_type": NULLABLE_STRING,
                        "sales_order_id": NULLABLE_CODE,
                        "quantity": NULLABLE_DECIMAL,
                        "quantity_received": NULLABLE_DECIMAL,
                        "quantity_scanned": NULLABLE_DECIMAL,
                    },
                    required=["id"],
                ),
            },
        },
        required=["id", "last_update_timestamp", "lines"],
    )

    def post_process(self, row: dict, context=None):
        row = super().post_process(row, context)
        if not isinstance(row.get("lines"), list):
            raise FatalAPIError("ItsPerfect puts_with_lines omitted the requested lines array.")
        return row


class QualitiesStream(ItsPerfectStream):
    name = "qualities"
    path = "/qualities"
    primary_keys: ClassVar[list[str]] = list(("id",))
    schema = object_schema(
        {
            "id": ID,
            "quality": NULLABLE_STRING,
            "active": NULLABLE_CODE,
            "sequence": NULLABLE_CODE,
            "item_number_generation_code": NULLABLE_STRING,
        }
    )

    def get_child_context(self, record: dict, context=None):
        return {"quality_id": record["id"]}


class QualityCompositionsStream(ItsPerfectStream):
    name = "quality_compositions"
    path = "/qualities/{quality_id}/composition"
    parent_stream_type = QualitiesStream
    primary_keys: ClassVar[list[str]] = list(("quality_id", "id"))
    schema = object_schema(
        {
            "quality_id": ID,
            "id": ID,
            "active": NULLABLE_CODE,
            "sequence": NULLABLE_CODE,
        }
    )

    def parse_response(self, response):
        if response.status_code == 200:
            try:
                payload = response.json()
            except ValueError as exc:
                raise FatalAPIError(
                    f"ItsPerfect returned malformed JSON for {self.path}."
                ) from exc
            if isinstance(payload, dict) and "id" in payload:
                yield payload
                return
        yield from super().parse_response(response)

    def get_next_page_token(self, response, previous_token):
        if response.status_code == 200:
            try:
                payload = response.json()
            except ValueError as exc:
                raise FatalAPIError(
                    f"ItsPerfect returned malformed JSON for {self.path}."
                ) from exc
            if isinstance(payload, dict) and "id" in payload:
                return None
        return super().get_next_page_token(response, previous_token)

    def post_process(self, row: dict, context=None):
        assert context is not None
        row["quality_id"] = context["quality_id"]
        return row
