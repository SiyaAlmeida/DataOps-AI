"""Payment-level Spark validation rules."""

PAYMENT_STATUSES = ("authorized", "captured", "failed", "refunded")
PAYMENT_FOREIGN_KEYS = {"payments": {"order_id": ("orders", "id")}}
