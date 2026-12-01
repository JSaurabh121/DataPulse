# DataPulse — Data Dictionary

## 1. Overview

The DataPulse Gold layer contains five analytical datasets derived from the Olist e-commerce dataset.

These datasets support order analysis, customer lifetime value, seller performance, revenue trends, and customer segmentation.

## 2. fact_orders

**Purpose:** Central fact table containing order-level information.

| Column | Description |
|---|---|
| order_id | Unique order identifier |
| customer_id | Customer identifier |
| order_status | Current order status |
| order_purchase_timestamp | Order purchase timestamp |

**Business use cases:**
- Total orders.
- Order status distribution.
- Order trends.
- Order-level analysis.

## 3. customer_lifetime_value

**Purpose:** Customer-level aggregation used to understand purchasing behavior and lifetime value.

| Column | Description |
|---|---|
| customer_unique_id | Unique customer identifier |
| total_orders | Number of orders placed |
| lifetime_value | Total customer spending |
| average_order_value | Average value per order |
| first_purchase | First purchase date |
| last_purchase | Most recent purchase date |
| customer_city | Customer city |
| customer_state | Customer state |

**Business use cases:**
- Identify high-value customers.
- Understand repeat purchasing.
- Analyze customer spending.
- Support customer segmentation.

## 4. seller_performance

**Purpose:** Aggregated seller-level performance metrics.

| Column | Description |
|---|---|
| seller_id | Unique seller identifier |
| delivered_orders | Number of delivered orders |
| items_sold | Total items sold |
| item_revenue | Revenue from items |
| freight_revenue | Revenue from freight |
| average_item_price | Average item price |
| seller_city | Seller city |
| seller_state | Seller state |

**Business use cases:**
- Rank sellers by revenue.
- Analyze seller performance.
- Compare seller locations.
- Track delivered orders and items sold.

## 5. daily_revenue

**Purpose:** Daily aggregation of e-commerce revenue and order activity.

| Column | Data type | Description |
|---|---|---|
| purchase_date | date | Date of customer purchase |
| delivered_orders | bigint | Number of delivered orders |
| revenue | double precision | Total revenue |
| item_revenue | double precision | Revenue generated from items |
| freight_revenue | double precision | Revenue generated from freight |
| unique_customers | bigint | Number of distinct customers |

**Business use cases:**
- Track daily revenue.
- Monitor delivered orders.
- Compare item and freight revenue.
- Analyze daily customer activity.
- Identify revenue trends.

## 6. dim_customers

**Purpose:** Customer dimension containing customer identity and geographical attributes.

| Column | Description |
|---|---|
| customer_id | Customer identifier |
| customer_unique_id | Unique customer identifier |
| customer_city | Customer city |
| customer_state | Customer state |

**Business use cases:**
- Customer geographical analysis.
- Customer-level filtering.
- Joining customer information with orders.

## 7. Dataset Relationships

The analytical datasets are connected through customer and seller identifiers.

```text
dim_customers
     |
     | customer_id
     |
     v
fact_orders
     |
     | customer_unique_id
     |
     v
customer_lifetime_value


seller_performance
     |
     | seller_id
     |
     v
Order item and seller source data


daily_revenue
     |
     v
Daily business performance
```

## 8. Data Quality Considerations

The analytical datasets should maintain:
- Valid identifiers.

Consistent data types.

No unexpected duplicate primary keys.

Non-negative financial measures where applicable.

Valid order statuses.

Consistent results across Pandas and PySpark implementations.