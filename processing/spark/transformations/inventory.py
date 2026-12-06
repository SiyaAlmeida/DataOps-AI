"""Inventory-level Spark validation rules."""

INVENTORY_FOREIGN_KEYS = {"inventory": {"product_id": ("products", "id")}}
