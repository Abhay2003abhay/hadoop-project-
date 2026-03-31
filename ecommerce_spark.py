# ============================================================
# E-Commerce Sales Analysis — PySpark
# Dataset: Olist Brazilian E-Commerce (Kaggle)
# Run with: spark-submit ecommerce_spark.py
#        or: pyspark (interactive shell, paste cell by cell)
# ============================================================

# %% [markdown]
# ## 1. Spark Session Setup

# %%
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, IntegerType
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import warnings
warnings.filterwarnings('ignore')

spark = SparkSession.builder \
    .appName("EcommerceAnalysis") \
    .config("spark.sql.warehouse.dir", "/user/hive/warehouse") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print(f"Spark version: {spark.version}")

# Plot style
plt.rcParams.update({
    'figure.dpi': 120,
    'font.size': 11,
    'axes.titlesize': 13,
    'axes.titleweight': 'bold',
    'axes.spines.top': False,
    'axes.spines.right': False,
})
COLORS = {'teal': '#1D9E75', 'amber': '#BA7517', 'coral': '#D85A30',
          'blue': '#378ADD', 'purple': '#7F77DD', 'gray': '#888780'}


# %% [markdown]
# ## 2. Load Data from HDFS

# %%
# Load from HDFS paths
HDFS_BASE = "hdfs://localhost:9000/ecommerce"

orders = spark.read.csv(f"{HDFS_BASE}/orders/olist_orders_dataset.csv",
                        header=True, inferSchema=True)
order_items = spark.read.csv(f"{HDFS_BASE}/order_items/olist_order_items_dataset.csv",
                             header=True, inferSchema=True)
products = spark.read.csv(f"{HDFS_BASE}/products/olist_products_dataset.csv",
                          header=True, inferSchema=True)
customers = spark.read.csv(f"{HDFS_BASE}/customers/olist_customers_dataset.csv",
                           header=True, inferSchema=True)
payments = spark.read.csv(f"{HDFS_BASE}/payments/olist_order_payments_dataset.csv",
                          header=True, inferSchema=True)
reviews = spark.read.csv(f"{HDFS_BASE}/reviews/olist_order_reviews_dataset.csv",
                         header=True, inferSchema=True)

print("Dataset sizes:")
for name, df in [("orders", orders), ("order_items", order_items),
                 ("products", products), ("customers", customers),
                 ("payments", payments), ("reviews", reviews)]:
    print(f"  {name}: {df.count():,} rows x {len(df.columns)} cols")


# %% [markdown]
# ## 3. Data Cleaning & Preprocessing

# %%
# Parse timestamp columns
orders = orders \
    .withColumn("purchase_ts",
                F.to_timestamp("order_purchase_timestamp", "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("delivered_ts",
                F.to_timestamp("order_delivered_customer_date", "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("estimated_ts",
                F.to_timestamp("order_estimated_delivery_date", "yyyy-MM-dd HH:mm:ss"))

# Add derived time columns
orders = orders \
    .withColumn("year_month", F.date_format("purchase_ts", "yyyy-MM")) \
    .withColumn("year",       F.year("purchase_ts")) \
    .withColumn("month",      F.month("purchase_ts")) \
    .withColumn("day_of_week",F.dayofweek("purchase_ts")) \
    .withColumn("delivery_days",
                F.datediff("delivered_ts", "purchase_ts").cast(DoubleType()))

# Add total value to order_items
order_items = order_items \
    .withColumn("total_value", F.col("price") + F.col("freight_value"))

# Register temp views for Spark SQL
orders.createOrReplaceTempView("orders")
order_items.createOrReplaceTempView("order_items")
products.createOrReplaceTempView("products")
customers.createOrReplaceTempView("customers")
payments.createOrReplaceTempView("payments")
reviews.createOrReplaceTempView("reviews")

print("Temp views registered.")
print(f"Date range: {orders.agg(F.min('purchase_ts'), F.max('purchase_ts')).collect()[0]}")


# %% [markdown]
# ## 4. Revenue Overview KPIs

# %%
kpis = spark.sql("""
    SELECT
        COUNT(DISTINCT o.order_id)               AS total_orders,
        COUNT(DISTINCT o.customer_id)            AS unique_customers,
        ROUND(SUM(oi.price), 2)                  AS total_product_revenue,
        ROUND(SUM(oi.freight_value), 2)          AS total_freight_revenue,
        ROUND(SUM(oi.total_value), 2)            AS total_revenue,
        ROUND(AVG(oi.total_value), 2)            AS avg_order_value
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'delivered'
""")

kpis.show()
kpi_row = kpis.collect()[0]
print("\n--- KEY PERFORMANCE INDICATORS ---")
print(f"Total orders:       {kpi_row['total_orders']:,}")
print(f"Unique customers:   {kpi_row['unique_customers']:,}")
print(f"Total revenue:      R$ {kpi_row['total_revenue']:,.2f}")
print(f"Avg order value:    R$ {kpi_row['avg_order_value']:,.2f}")


# %% [markdown]
# ## 5. Monthly Revenue Trend

# %%
monthly = spark.sql("""
    SELECT
        o.year_month,
        COUNT(DISTINCT o.order_id)           AS orders,
        ROUND(SUM(oi.price), 2)              AS revenue
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'delivered'
      AND o.year_month IS NOT NULL
    GROUP BY o.year_month
    ORDER BY o.year_month
""").toPandas()

# Add 3-month rolling average
monthly['revenue_roll3'] = monthly['revenue'].rolling(3).mean()

fig, ax1 = plt.subplots(figsize=(13, 5))
ax2 = ax1.twinx()

ax1.bar(monthly['year_month'], monthly['revenue'],
        color=COLORS['teal'], alpha=0.6, label='Monthly revenue')
ax1.plot(monthly['year_month'], monthly['revenue_roll3'],
         color=COLORS['coral'], linewidth=2.5, label='3-month avg', zorder=5)
ax2.plot(monthly['year_month'], monthly['orders'],
         color=COLORS['blue'], linestyle='--', linewidth=1.5, marker='o',
         markersize=3, label='Orders')

ax1.set_ylabel('Revenue (R$)', color=COLORS['teal'])
ax2.set_ylabel('Order count', color=COLORS['blue'])
ax1.set_xlabel('Month')
ax1.set_title('Monthly Revenue Trend with 3-Month Rolling Average')
plt.xticks(rotation=45, ha='right')

lines = ax1.get_lines() + [ax1.patches[0]] + ax2.get_lines()
labels = ['3-month avg', 'Monthly revenue', 'Orders']
ax1.legend(lines[:2] + ax2.get_lines(), labels, loc='upper left')

plt.tight_layout()
plt.savefig('01_monthly_revenue.png', bbox_inches='tight')
plt.show()


# %% [markdown]
# ## 6. Top Product Categories by Revenue

# %%
categories = spark.sql("""
    SELECT
        COALESCE(p.product_category_name, 'unknown') AS category,
        COUNT(DISTINCT oi.order_id)                  AS orders,
        ROUND(SUM(oi.price), 2)                      AS revenue,
        ROUND(AVG(oi.price), 2)                      AS avg_price
    FROM order_items oi
    JOIN products p ON oi.product_id = p.product_id
    JOIN orders o ON oi.order_id = o.order_id
    WHERE o.order_status = 'delivered'
    GROUP BY p.product_category_name
    ORDER BY revenue DESC
    LIMIT 15
""").toPandas()

fig, ax = plt.subplots(figsize=(10, 6))
bars = ax.barh(categories['category'][::-1], categories['revenue'][::-1],
               color=COLORS['amber'], edgecolor='white')
ax.set_xlabel('Total revenue (R$)')
ax.set_title('Top 15 Product Categories by Revenue')
ax.xaxis.set_major_formatter(mtick.FuncFormatter(lambda x, _: f'R${x/1000:.0f}K'))
for bar, val in zip(bars, categories['avg_price'][::-1]):
    ax.text(bar.get_width() + 200, bar.get_y() + bar.get_height() / 2,
            f'avg R${val:.0f}', va='center', fontsize=9, color=COLORS['gray'])
plt.tight_layout()
plt.savefig('02_top_categories.png', bbox_inches='tight')
plt.show()


# %% [markdown]
# ## 7. Customer Geographic Distribution

# %%
state_orders = spark.sql("""
    SELECT
        c.customer_state                            AS state,
        COUNT(DISTINCT o.order_id)                  AS orders,
        ROUND(SUM(oi.price), 2)                     AS revenue
    FROM orders o
    JOIN customers c ON o.customer_id = c.customer_id
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'delivered'
    GROUP BY c.customer_state
    ORDER BY orders DESC
""").toPandas()

fig, axes = plt.subplots(1, 2, figsize=(13, 5))

axes[0].bar(state_orders['state'][:10], state_orders['orders'][:10],
            color=COLORS['purple'], edgecolor='white')
axes[0].set_title('Top 10 states by order volume')
axes[0].set_xlabel('State')
axes[0].set_ylabel('Orders')
plt.setp(axes[0].xaxis.get_majorticklabels(), rotation=30)

axes[1].bar(state_orders['state'][:10], state_orders['revenue'][:10],
            color=COLORS['blue'], edgecolor='white')
axes[1].set_title('Top 10 states by revenue')
axes[1].set_xlabel('State')
axes[1].set_ylabel('Revenue (R$)')
axes[1].yaxis.set_major_formatter(mtick.FuncFormatter(lambda x, _: f'R${x/1e6:.1f}M'))
plt.setp(axes[1].xaxis.get_majorticklabels(), rotation=30)

plt.tight_layout()
plt.savefig('03_state_distribution.png', bbox_inches='tight')
plt.show()


# %% [markdown]
# ## 8. Delivery Performance Analysis

# %%
delivery = spark.sql("""
    SELECT
        c.customer_state                            AS state,
        ROUND(AVG(o.delivery_days), 1)             AS avg_days,
        COUNT(*)                                    AS deliveries
    FROM orders o
    JOIN customers c ON o.customer_id = c.customer_id
    WHERE o.order_status = 'delivered'
      AND o.delivery_days IS NOT NULL
      AND o.delivery_days > 0
    GROUP BY c.customer_state
    HAVING COUNT(*) > 50
    ORDER BY avg_days ASC
""").toPandas()

fig, ax = plt.subplots(figsize=(12, 5))
colors = [COLORS['teal'] if d <= 10 else COLORS['amber'] if d <= 15
          else COLORS['coral'] for d in delivery['avg_days']]
ax.bar(delivery['state'], delivery['avg_days'], color=colors, edgecolor='white')
ax.axhline(delivery['avg_days'].mean(), color='black', linestyle='--',
           linewidth=1.2, label=f"National avg: {delivery['avg_days'].mean():.1f} days")
ax.set_xlabel('State')
ax.set_ylabel('Avg delivery days')
ax.set_title('Average Delivery Time by State')
ax.legend()
plt.xticks(rotation=45, ha='right')
plt.tight_layout()
plt.savefig('04_delivery_performance.png', bbox_inches='tight')
plt.show()

late = orders.filter(
    (F.col("order_status") == "delivered") &
    (F.col("delivered_ts") > F.col("estimated_ts"))
).count()
total_delivered = orders.filter(F.col("order_status") == "delivered").count()
print(f"\nLate deliveries: {late:,} / {total_delivered:,} ({late/total_delivered:.1%})")


# %% [markdown]
# ## 9. PySpark Window Functions — Running Revenue & Category Ranking

# %%
# Monthly running total revenue using window function
monthly_spark = spark.sql("""
    SELECT
        o.year_month,
        ROUND(SUM(oi.price), 2) AS monthly_revenue
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'delivered'
    GROUP BY o.year_month
""")

window_spec = Window.orderBy("year_month").rowsBetween(Window.unboundedPreceding, 0)
monthly_spark = monthly_spark.withColumn(
    "running_revenue", F.round(F.sum("monthly_revenue").over(window_spec), 2)
)
print("Running revenue totals:")
monthly_spark.show(24)

# Rank product categories by revenue within each year
category_year = spark.sql("""
    SELECT
        o.year,
        COALESCE(p.product_category_name, 'unknown') AS category,
        ROUND(SUM(oi.price), 2) AS revenue
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    JOIN products p ON oi.product_id = p.product_id
    WHERE o.order_status = 'delivered' AND o.year IS NOT NULL
    GROUP BY o.year, p.product_category_name
""")

window_rank = Window.partitionBy("year").orderBy(F.desc("revenue"))
category_year = category_year.withColumn("rank_in_year", F.rank().over(window_rank))

print("\nTop 5 categories per year:")
category_year.filter(F.col("rank_in_year") <= 5).orderBy("year", "rank_in_year").show(20)


# %% [markdown]
# ## 10. Review Score Analysis

# %%
review_dist = spark.sql("""
    SELECT
        r.review_score,
        COUNT(*)                                    AS count,
        ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
    FROM reviews r
    GROUP BY r.review_score
    ORDER BY r.review_score
""").toPandas()

fig, axes = plt.subplots(1, 2, figsize=(12, 5))

score_colors = [COLORS['coral'], COLORS['amber'], COLORS['gray'],
                COLORS['teal'], COLORS['blue']]
axes[0].bar(review_dist['review_score'].astype(str), review_dist['count'],
            color=score_colors, edgecolor='white')
axes[0].set_title('Review score distribution')
axes[0].set_xlabel('Score')
axes[0].set_ylabel('Review count')
for i, (cnt, pct) in enumerate(zip(review_dist['count'], review_dist['pct'])):
    axes[0].text(i, cnt + 500, f'{pct}%', ha='center', fontsize=10)

review_by_cat = spark.sql("""
    SELECT
        COALESCE(p.product_category_name, 'unknown') AS category,
        ROUND(AVG(r.review_score), 2)               AS avg_score,
        COUNT(r.review_id)                          AS reviews
    FROM reviews r
    JOIN orders o ON r.order_id = o.order_id
    JOIN order_items oi ON o.order_id = oi.order_id
    JOIN products p ON oi.product_id = p.product_id
    GROUP BY p.product_category_name
    HAVING COUNT(r.review_id) > 200
    ORDER BY avg_score ASC
    LIMIT 10
""").toPandas()

axes[1].barh(review_by_cat['category'], review_by_cat['avg_score'],
             color=COLORS['coral'], edgecolor='white')
axes[1].set_title('10 lowest-rated categories (min 200 reviews)')
axes[1].set_xlabel('Avg review score')
axes[1].set_xlim(0, 5)

plt.suptitle('Review Score Analysis', fontsize=13, fontweight='bold')
plt.tight_layout()
plt.savefig('05_review_analysis.png', bbox_inches='tight')
plt.show()


# %% [markdown]
# ## 11. Export Results & Summary

# %%
# Save key aggregations as CSV for dashboard / report use
output_base = "hdfs://localhost:9000/ecommerce/outputs"

monthly_spark.write.csv(f"{output_base}/monthly_revenue", header=True, mode="overwrite")

category_year.filter(F.col("rank_in_year") <= 10) \
    .write.csv(f"{output_base}/category_rankings", header=True, mode="overwrite")

print("Outputs written to HDFS.")

# Final summary print
print("\n" + "=" * 55)
print("PROJECT SUMMARY — KEY FINDINGS")
print("=" * 55)
print(f"Total delivered orders:   {total_delivered:,}")
print(f"Late delivery rate:       {late/total_delivered:.1%}")
top_cat = categories.iloc[0]
print(f"Top revenue category:     {top_cat['category']} (R${top_cat['revenue']:,.0f})")
fastest_state = delivery.iloc[0]
print(f"Fastest delivery state:   {fastest_state['state']} ({fastest_state['avg_days']} days avg)")
slowest_state = delivery.iloc[-1]
print(f"Slowest delivery state:   {slowest_state['state']} ({slowest_state['avg_days']} days avg)")
print("=" * 55)

spark.stop()
