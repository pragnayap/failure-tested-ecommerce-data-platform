from decimal import Decimal
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class OrderItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    product_id: str = Field(min_length=1)
    description: str
    quantity: int = Field(gt=0)
    unit_price: Decimal = Field(gt=0)


class OrderEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1)
    event_type: Literal["order_placed"]
    order_id: str = Field(min_length=1)
    customer_id: str = Field(min_length=1)
    country: str = Field(min_length=1)
    ordered_at: AwareDatetime
    items: list[OrderItem] = Field(min_length=1)

    def total(self):
        return sum(item.quantity * item.unit_price for item in self.items)
