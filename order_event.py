from decimal import Decimal
from typing import Literal, Optional

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator


class OrderEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1)
    event_type: Literal[
        "order_created", "order_updated", "order_cancelled", "customer_updated"
    ]
    order_id: Optional[str] = Field(min_length=1)
    customer_id: str = Field(min_length=1)
    product_id: Optional[str] = Field(min_length=1)
    quantity: Optional[int] = Field(gt=0)
    price: Optional[Decimal] = Field(gt=0)
    currency: Optional[Literal["GBP"]]
    event_time: AwareDatetime
    created_at: AwareDatetime

    @model_validator(mode="after")
    def check_order_fields(self):
        order_fields = [
            self.order_id,
            self.product_id,
            self.quantity,
            self.price,
            self.currency,
        ]
        if self.event_type == "customer_updated":
            if any(value is not None for value in order_fields):
                raise ValueError("customer_updated must not contain order fields")
        elif any(value is None for value in order_fields):
            raise ValueError(f"{self.event_type} must contain all order fields")
        return self
