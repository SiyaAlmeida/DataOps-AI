"""Order and order-item Spark validation rules."""

ORDER_STATUSES = ("pending", "processing", "shipped", "delivered", "cancelled")
ORDER_FOREIGN_KEYS = {"orders": {"customer_id": ("customers", "id")}}
ORDER_ITEM_FOREIGN_KEYS = {
    "order_items": {"order_id": ("orders", "id"), "product_id": ("products", "id")}
}
