import csv
from datetime import datetime

from openpyxl import load_workbook

SOURCE = "data/online_retail_II.xlsx"
TARGET = "data/seed_orders.csv"
START = datetime(2009, 12, 1)
END = datetime(2009, 12, 8)
COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer ID",
    "Country",
]


def is_usable(row):
    return (
        START <= row["InvoiceDate"] < END
        and not str(row["Invoice"]).upper().startswith("C")
        and row["Customer ID"] is not None
        and row["Quantity"] > 0
        and row["Price"] > 0
    )


def main():
    sheet = load_workbook(SOURCE, read_only=True).worksheets[0]
    rows = sheet.iter_rows(values_only=True)
    header = next(rows)
    kept = 0

    with open(TARGET, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=COLUMNS)
        writer.writeheader()
        for values in rows:
            row = dict(zip(header, values))
            if is_usable(row):
                row["Customer ID"] = int(row["Customer ID"])
                writer.writerow(row)
                kept += 1

    print(f"Saved {kept} rows to {TARGET}")


if __name__ == "__main__":
    main()
