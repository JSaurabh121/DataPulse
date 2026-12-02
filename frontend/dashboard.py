
import os

import pandas as pd
import plotly.express as px
import requests
import streamlit as st


# ============================================================
# CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="DataPulse | Analytics Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

API_BASE_URL = os.getenv(
    "DATAPULSE_API_URL",
    "http://127.0.0.1:8000",
).rstrip("/")


# ============================================================
# STYLING
# ============================================================

st.markdown(
    """
    <style>
    .block-container {
        padding-top: 1.5rem;
        padding-bottom: 2rem;
    }

    [data-testid="stMetric"] {
        background: rgba(128,128,128,.08);
        border: 1px solid rgba(128,128,128,.18);
        padding: 16px;
        border-radius: 12px;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


# ============================================================
# API HELPERS
# ============================================================

@st.cache_data(ttl=30, show_spinner=False)
def fetch_api(endpoint, params=None):
    try:
        response = requests.get(
            f"{API_BASE_URL}{endpoint}",
            params=params,
            timeout=45,
        )
        response.raise_for_status()
        return response.json()

    except requests.RequestException as exc:
        return {"_error": str(exc)}

    except ValueError as exc:
        return {"_error": str(exc)}


def get_rows(response):
    if isinstance(response, list):
        return response

    if isinstance(response, dict):
        for key in ["data", "results", "records", "rows"]:
            if isinstance(response.get(key), list):
                return response[key]

    return []


def get_df(response):
    return pd.DataFrame(get_rows(response))


def find_column(columns, candidates):
    for column in candidates:
        if column in columns:
            return column
    return None


def format_number(value):
    try:
        return f"{float(value):,.0f}"
    except (TypeError, ValueError):
        return "0"


def format_currency(value):
    try:
        return f"R$ {float(value):,.2f}"
    except (TypeError, ValueError):
        return "R$ 0.00"


def show_table(df):
    if df.empty:
        st.info("No records available.")
    else:
        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True,
        )


def show_chart(df, x, y, title, chart_type="bar"):
    if df.empty or x not in df.columns or y not in df.columns:
        st.info(f"Chart data unavailable: {title}")
        return

    if chart_type == "line":
        fig = px.line(
            df,
            x=x,
            y=y,
            title=title,
            markers=True,
        )
    else:
        fig = px.bar(
            df,
            x=x,
            y=y,
            title=title,
        )

    fig.update_layout(
        height=380,
        margin=dict(l=20, r=20, t=60, b=20),
    )

    st.plotly_chart(fig, use_container_width=True)


# ============================================================
# OVERVIEW TABLE COUNT PARSER
# ============================================================

def get_table_counts(response):
    """
    Supports common API response structures:
    - {"tables": {"fact_orders": 99441}}
    - {"tables": [{"table_name": "fact_orders", "row_count": 99441}]}
    - {"data": {...}}
    """

    if not isinstance(response, dict):
        return {}

    source = response.get(
        "tables",
        response.get("data", response),
    )

    counts = {}

    if isinstance(source, dict):
        for name, value in source.items():

            if isinstance(value, (int, float)):
                counts[name] = int(value)

            elif isinstance(value, dict):
                count = value.get(
                    "row_count",
                    value.get(
                        "count",
                        value.get("total", value.get("records")),
                    ),
                )

                if count is not None:
                    counts[name] = int(count)

    elif isinstance(source, list):
        for item in source:

            if not isinstance(item, dict):
                continue

            name = item.get(
                "table_name",
                item.get("name", item.get("table")),
            )

            count = item.get(
                "row_count",
                item.get(
                    "count",
                    item.get("total", item.get("records")),
                ),
            )

            if name is not None and count is not None:
                counts[name] = int(count)

    return counts


# ============================================================
# ORDERS API HELPER
# ============================================================

def fetch_orders_page(
    page=1,
    page_size=20,
    search=None,
    status=None,
    start_date=None,
    end_date=None,
):

    params = {
        "page": page,
        "page_size": page_size,
    }

    if search and search.strip():
        params["search"] = search.strip()

    if status and status != "All":
        params["status"] = status

    if start_date:
        params["start_date"] = start_date.isoformat()

    if end_date:
        params["end_date"] = end_date.isoformat()

    result = fetch_api(
        "/api/v1/orders/recent",
        params=params,
    )

    if not isinstance(result, dict):
        return {
            "data": [],
            "total_records": 0,
            "total_pages": 0,
            "available_statuses": [],
            "_error": "Invalid orders API response",
        }

    if "_error" in result:
        return {
            "data": [],
            "total_records": 0,
            "total_pages": 0,
            "available_statuses": [],
            "_error": result["_error"],
        }

    return result


# ============================================================
# SIDEBAR
# ============================================================

st.sidebar.title("📊 DataPulse")
st.sidebar.caption("E-Commerce Analytics Platform")

page = st.sidebar.radio(
    "Navigation",
    [
        "Overview",
        "Revenue Analytics",
        "Customer Analytics",
        "Seller Analytics",
        "Orders",
        "Geographical Analytics",
    ],
)

st.sidebar.divider()
st.sidebar.caption("FastAPI · PostgreSQL · Streamlit")


# ============================================================
# PAGE 1 — OVERVIEW
# ============================================================

if page == "Overview":

    st.title("📊 Business Overview")

    st.write(
        "Monitor your e-commerce business performance "
        "using the DataPulse analytics warehouse."
    )

    with st.spinner("Loading business metrics..."):

        overview_response = fetch_api(
            "/api/v1/overview"
        )

        revenue_response = fetch_api(
            "/api/v1/revenue/daily",
            {"limit": 365},
        )

        customers_response = fetch_api(
            "/api/v1/customers/top",
            {"limit": 10},
        )

        sellers_response = fetch_api(
            "/api/v1/sellers/top",
            {"limit": 10},
        )

        # Fetch actual total order count.
        orders_response = fetch_orders_page(
            page=1,
            page_size=1,
        )

        customer_geo_response = fetch_api(
            "/api/v1/geography/customers"
        )

        seller_geo_response = fetch_api(
            "/api/v1/geography/sellers"
        )

    counts = get_table_counts(overview_response)

    revenue_df = get_df(revenue_response)
    customers_df = get_df(customers_response)
    sellers_df = get_df(sellers_response)

    customer_geo_df = get_df(customer_geo_response)
    seller_geo_df = get_df(seller_geo_response)

    # Orders KPI: use pagination API total_records.
    total_orders = orders_response.get(
        "total_records",
        counts.get("fact_orders", 0),
    )

    # Customer KPI: use warehouse table count.
    total_customers = counts.get(
        "dim_customers",
        counts.get("customers"),
    )

    if total_customers is None:
        customer_count_col = find_column(
            customer_geo_df.columns,
            ["total_customers", "customer_count", "customers"],
        )

        if customer_count_col:
            total_customers = pd.to_numeric(
                customer_geo_df[customer_count_col],
                errors="coerce",
            ).fillna(0).sum()
        else:
            total_customers = 0

    # Seller KPI: use warehouse table count.
    total_sellers = counts.get(
        "seller_performance",
        counts.get("sellers"),
    )

    if total_sellers is None:
        seller_count_col = find_column(
            seller_geo_df.columns,
            ["total_sellers", "seller_count", "sellers"],
        )

        if seller_count_col:
            total_sellers = pd.to_numeric(
                seller_geo_df[seller_count_col],
                errors="coerce",
            ).fillna(0).sum()
        else:
            total_sellers = 0

    # Revenue
    revenue_col = find_column(
        revenue_df.columns,
        [
            "delivered_revenue",
            "total_revenue",
            "revenue",
            "gross_revenue",
        ],
    )

    total_revenue = 0

    if revenue_col:
        total_revenue = pd.to_numeric(
            revenue_df[revenue_col],
            errors="coerce",
        ).fillna(0).sum()

    # KPI CARDS
    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Warehouse Orders",
        format_number(total_orders),
    )

    c2.metric(
        "Total Customers",
        format_number(total_customers),
    )

    c3.metric(
        "Total Sellers",
        format_number(total_sellers),
    )

    c4.metric(
        "Revenue in Loaded Period",
        format_currency(total_revenue),
    )

    if orders_response.get("_error"):
        st.warning(
            f"Orders KPI error: {orders_response['_error']}"
        )

    if overview_response.get("_error"):
        st.warning(
            f"Overview API error: {overview_response['_error']}"
        )

    st.divider()

    # DAILY REVENUE
    st.subheader("Daily Revenue Trend")

    date_col = find_column(
        revenue_df.columns,
        [
            "purchase_date",
            "order_date",
            "date",
            "day",
        ],
    )

    if date_col and revenue_col:
        show_chart(
            revenue_df,
            date_col,
            revenue_col,
            "Daily Revenue",
            "line",
        )
    else:
        show_table(revenue_df)

    # TOP CUSTOMERS AND SELLERS
    left, right = st.columns(2)

    with left:
        st.subheader("Top Customers")
        show_table(customers_df)

    with right:
        st.subheader("Top Sellers")
        show_table(sellers_df)


# ============================================================
# PAGE 2 — REVENUE ANALYTICS
# ============================================================

elif page == "Revenue Analytics":

    st.title("💰 Revenue Analytics")

    response = fetch_api(
        "/api/v1/revenue/daily",
        {"limit": 1000},
    )

    df = get_df(response)

    if df.empty:
        st.warning("No revenue records returned by API.")

    else:

        revenue_col = find_column(
            df.columns,
            [
                "delivered_revenue",
                "total_revenue",
                "revenue",
                "gross_revenue",
            ],
        )

        date_col = find_column(
            df.columns,
            [
                "purchase_date",
                "order_date",
                "date",
                "day",
            ],
        )

        orders_col = find_column(
            df.columns,
            [
                "delivered_orders",
                "total_orders",
                "order_count",
            ],
        )

        c1, c2 = st.columns(2)

        if revenue_col:
            c1.metric(
                "Total Revenue",
                format_currency(
                    pd.to_numeric(
                        df[revenue_col],
                        errors="coerce",
                    ).fillna(0).sum()
                ),
            )

        if orders_col:
            c2.metric(
                "Total Orders",
                format_number(
                    pd.to_numeric(
                        df[orders_col],
                        errors="coerce",
                    ).fillna(0).sum()
                ),
            )

        if date_col and revenue_col:
            st.subheader("Revenue Over Time")

            show_chart(
                df,
                date_col,
                revenue_col,
                "Revenue Trend",
                "line",
            )

        st.subheader("Revenue Records")
        show_table(df)

        st.download_button(
            "⬇️ Download Revenue CSV",
            df.to_csv(index=False).encode("utf-8"),
            "datapulse_revenue.csv",
            "text/csv",
        )


# ============================================================
# PAGE 3 — CUSTOMER ANALYTICS
# ============================================================

elif page == "Customer Analytics":

    st.title("👥 Customer Analytics")

    response = fetch_api(
        "/api/v1/customers/top",
        {"limit": 100},
    )

    df = get_df(response)

    if df.empty:
        st.warning("No customer records returned by API.")

    else:

        value_col = find_column(
            df.columns,
            [
                "lifetime_value",
                "total_revenue",
                "total_spent",
                "customer_lifetime_value",
            ],
        )

        orders_col = find_column(
            df.columns,
            [
                "total_orders",
                "order_count",
            ],
        )

        customer_col = find_column(
            df.columns,
            [
                "customer_unique_id",
                "customer_id",
            ],
        )

        c1, c2 = st.columns(2)

        c1.metric(
            "Customers in Result",
            format_number(len(df)),
        )

        if value_col:
            c2.metric(
                "Combined Lifetime Value",
                format_currency(
                    pd.to_numeric(
                        df[value_col],
                        errors="coerce",
                    ).fillna(0).sum()
                ),
            )

        if customer_col and value_col:
            st.subheader("Top Customers by Lifetime Value")

            show_chart(
                df.head(20),
                customer_col,
                value_col,
                "Customer Lifetime Value",
            )

        if customer_col and orders_col:
            st.subheader("Orders per Customer")

            show_chart(
                df.head(20),
                customer_col,
                orders_col,
                "Customer Orders",
            )

        st.subheader("Customer Details")
        show_table(df)

        st.download_button(
            "⬇️ Download Customer CSV",
            df.to_csv(index=False).encode("utf-8"),
            "datapulse_customers.csv",
            "text/csv",
        )


# ============================================================
# PAGE 4 — SELLER ANALYTICS
# ============================================================

elif page == "Seller Analytics":

    st.title("🏪 Seller Analytics")

    response = fetch_api(
        "/api/v1/sellers/top",
        {"limit": 100},
    )

    df = get_df(response)

    if df.empty:
        st.warning("No seller records returned by API.")

    else:

        revenue_col = find_column(
            df.columns,
            [
                "item_revenue",
                "total_revenue",
                "revenue",
            ],
        )

        orders_col = find_column(
            df.columns,
            [
                "delivered_orders",
                "total_orders",
                "order_count",
            ],
        )

        items_col = find_column(
            df.columns,
            [
                "items_sold",
                "total_items",
            ],
        )

        seller_col = find_column(
            df.columns,
            ["seller_id"],
        )

        c1, c2, c3 = st.columns(3)

        c1.metric(
            "Sellers in Result",
            format_number(len(df)),
        )

        if revenue_col:
            c2.metric(
                "Revenue in Result",
                format_currency(
                    pd.to_numeric(
                        df[revenue_col],
                        errors="coerce",
                    ).fillna(0).sum()
                ),
            )

        if orders_col:
            c3.metric(
                "Delivered Orders",
                format_number(
                    pd.to_numeric(
                        df[orders_col],
                        errors="coerce",
                    ).fillna(0).sum()
                ),
            )

        if seller_col and revenue_col:
            st.subheader("Top Sellers by Revenue")

            show_chart(
                df.head(20),
                seller_col,
                revenue_col,
                "Seller Item Revenue",
            )

        if seller_col and items_col:
            st.subheader("Items Sold by Seller")

            show_chart(
                df.head(20),
                seller_col,
                items_col,
                "Seller Items Sold",
            )

        st.subheader("Seller Performance Details")
        show_table(df)

        st.download_button(
            "⬇️ Download Seller CSV",
            df.to_csv(index=False).encode("utf-8"),
            "datapulse_sellers.csv",
            "text/csv",
        )


# ============================================================
# PAGE 5 — ORDERS
# ============================================================

elif page == "Orders":

    st.title("📦 Orders Management")

    st.write(
        "Search, filter and explore all orders "
        "from the DataPulse warehouse."
    )

    # SESSION STATE
    defaults = {
        "dp_order_page": 1,
        "dp_order_page_size": 20,
        "dp_order_search": "",
        "dp_order_status": "All",
        "dp_order_use_dates": False,
        "dp_order_start": None,
        "dp_order_end": None,
    }

    for key, value in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = value

    # FILTER FORM
    st.subheader("Search and Filters")

    with st.form("orders_filter_form"):

        c1, c2 = st.columns(2)

        with c1:
            search_value = st.text_input(
                "Search Order ID or Customer ID",
                value=st.session_state.dp_order_search,
                placeholder="Enter order or customer ID",
            )

        with c2:
            page_size_value = st.selectbox(
                "Records per page",
                [20, 50, 100],
                index=[20, 50, 100].index(
                    st.session_state.dp_order_page_size
                ),
            )

        use_dates = st.checkbox(
            "Enable purchase date filter",
            value=st.session_state.dp_order_use_dates,
        )

        d1, d2 = st.columns(2)

        with d1:
            start_value = st.date_input(
                "Start Date",
                value=st.session_state.dp_order_start,
                disabled=not use_dates,
            )

        with d2:
            end_value = st.date_input(
                "End Date",
                value=st.session_state.dp_order_end,
                disabled=not use_dates,
            )

        apply_filters = st.form_submit_button(
            "🔍 Apply Filters",
            use_container_width=True,
        )

    if apply_filters:

        st.session_state.dp_order_search = search_value.strip()

        st.session_state.dp_order_page_size = page_size_value

        st.session_state.dp_order_use_dates = use_dates

        st.session_state.dp_order_start = (
            start_value if use_dates else None
        )

        st.session_state.dp_order_end = (
            end_value if use_dates else None
        )

        st.session_state.dp_order_page = 1

        st.rerun()

    # STATUS FILTER
    status_meta = fetch_orders_page(
        page=1,
        page_size=1,
    )

    available_statuses = status_meta.get(
        "available_statuses",
        [],
    )

    if not isinstance(available_statuses, list):
        available_statuses = []

    status_options = ["All"] + available_statuses

    if st.session_state.dp_order_status not in status_options:
        st.session_state.dp_order_status = "All"

    selected_status = st.selectbox(
        "Order Status",
        status_options,
        index=status_options.index(
            st.session_state.dp_order_status
        ),
    )

    if selected_status != st.session_state.dp_order_status:
        st.session_state.dp_order_status = selected_status
        st.session_state.dp_order_page = 1
        st.rerun()

    # OPTIONAL DATE FILTERS
    start_date = None
    end_date = None

    if st.session_state.dp_order_use_dates:
        start_date = st.session_state.dp_order_start
        end_date = st.session_state.dp_order_end

    # FETCH CURRENT PAGE
    orders_result = fetch_orders_page(
        page=st.session_state.dp_order_page,
        page_size=st.session_state.dp_order_page_size,
        search=st.session_state.dp_order_search,
        status=st.session_state.dp_order_status,
        start_date=start_date,
        end_date=end_date,
    )

    if orders_result.get("_error"):
        st.error(
            f"Orders API error: {orders_result['_error']}"
        )

    orders_df = pd.DataFrame(
        orders_result.get("data", [])
    )

    total_records = int(
        orders_result.get("total_records", 0) or 0
    )

    total_pages = int(
        orders_result.get("total_pages", 0) or 0
    )

    current_page = int(
        orders_result.get(
            "page",
            st.session_state.dp_order_page,
        ) or 1
    )

    # METRICS
    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Total Matching Orders",
        format_number(total_records),
    )

    c2.metric(
        "Current Page",
        f"{current_page:,} / {max(total_pages, 1):,}",
    )

    c3.metric(
        "Records on This Page",
        format_number(len(orders_df)),
    )

    st.divider()

    # ORDERS TABLE
    st.subheader("Order Records")

    if not orders_df.empty:

        show_table(orders_df)

        st.download_button(
            "⬇️ Download Current Page CSV",
            orders_df.to_csv(index=False).encode("utf-8"),
            f"datapulse_orders_page_{current_page}.csv",
            "text/csv",
        )

    else:
        st.warning(
            "No orders found. Try clearing your filters."
        )

    # PAGINATION
    st.divider()

    previous_col, page_col, next_col = st.columns(
        [1, 2, 1]
    )

    with previous_col:

        if st.button(
            "⬅️ Previous",
            disabled=current_page <= 1,
            use_container_width=True,
        ):
            st.session_state.dp_order_page = current_page - 1
            st.rerun()

    with page_col:

        st.markdown(
            f"""
            <div style="text-align:center;padding-top:8px">
                Page <b>{current_page:,}</b> of
                <b>{max(total_pages, 1):,}</b>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with next_col:

        if st.button(
            "Next ➡️",
            disabled=(
                total_pages == 0
                or current_page >= total_pages
            ),
            use_container_width=True,
        ):
            st.session_state.dp_order_page = current_page + 1
            st.rerun()

    st.caption(
        f"Showing {len(orders_df):,} records out of "
        f"{total_records:,} matching orders."
    )


# ============================================================
# PAGE 6 — GEOGRAPHICAL ANALYTICS
# ============================================================

elif page == "Geographical Analytics":

    st.title("🌍 Geographical Analytics")

    st.write(
        "Explore customer and seller performance "
        "across Brazilian states and cities."
    )

    customer_response = fetch_api(
        "/api/v1/geography/customers"
    )

    city_response = fetch_api(
        "/api/v1/geography/cities",
        {"limit": 20},
    )

    seller_response = fetch_api(
        "/api/v1/geography/sellers"
    )

    customer_df = get_df(customer_response)
    city_df = get_df(city_response)
    seller_df = get_df(seller_response)

    # CUSTOMER STATE ANALYTICS
    st.subheader("Customer Distribution by State")

    state_col = find_column(
        customer_df.columns,
        ["customer_state", "state"],
    )

    customer_count_col = find_column(
        customer_df.columns,
        [
            "total_customers",
            "customer_count",
            "customers",
        ],
    )

    if state_col and customer_count_col:
        show_chart(
            customer_df,
            state_col,
            customer_count_col,
            "Customers by State",
        )

    show_table(customer_df)

    st.divider()

    # CITY ANALYTICS
    st.subheader("Top Customer Cities")

    city_col = find_column(
        city_df.columns,
        ["customer_city", "city"],
    )

    city_count_col = find_column(
        city_df.columns,
        [
            "total_customers",
            "customer_count",
            "customers",
        ],
    )

    if city_col and city_count_col:
        show_chart(
            city_df.head(20),
            city_col,
            city_count_col,
            "Top Cities by Customer Count",
        )

    show_table(city_df)

    st.divider()

    # SELLER STATE ANALYTICS
    st.subheader("Seller Distribution by State")

    seller_state_col = find_column(
        seller_df.columns,
        ["seller_state", "state"],
    )

    seller_count_col = find_column(
        seller_df.columns,
        [
            "total_sellers",
            "seller_count",
            "sellers",
        ],
    )

    if seller_state_col and seller_count_col:
        show_chart(
            seller_df,
            seller_state_col,
            seller_count_col,
            "Sellers by State",
        )

    show_table(seller_df)

    # DOWNLOADS
    st.divider()

    d1, d2 = st.columns(2)

    with d1:
        if not customer_df.empty:
            st.download_button(
                "⬇️ Customer Geography CSV",
                customer_df.to_csv(index=False).encode("utf-8"),
                "datapulse_customer_geography.csv",
                "text/csv",
            )

    with d2:
        if not seller_df.empty:
            st.download_button(
                "⬇️ Seller Geography CSV",
                seller_df.to_csv(index=False).encode("utf-8"),
                "datapulse_seller_geography.csv",
                "text/csv",
            )


# ============================================================
# FOOTER
# ============================================================

st.sidebar.divider()

st.sidebar.caption(
    "DataPulse Analytics | Built with Streamlit"
)
