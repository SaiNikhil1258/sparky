-- Question file for spark_sql.py. Add your own at the end; the format is explained below.
--   -- @question 18.1        a new number
--   -- @text What to do.     the wording shown
--   SELECT ...;              the correct solution: end each statement with ;
-- Optional: -- @hint text | -- @show code shown with the question | -- @mode predict (type the rows)
--   -- @order 2 (column that must stay in order) | -- @max_shuffles 1 | -- @plan_without Join | -- @plan_needs text


-- @section LEVEL 0: LOOK AROUND

-- @question 0.1
-- @text List every table and view you can query.
SHOW TABLES;

-- @question 0.2
-- @text Show the column names and data types of the customers table (describe it).
DESCRIBE customers;

-- @question 0.3
-- @text Show any 10 rows of customers with all columns.
SELECT * FROM customers LIMIT 10;

-- @question 0.4
-- @text Count all rows in orders.
SELECT COUNT(*) AS n_orders FROM orders;

-- @section LEVEL 1: FILTER, SORT, LIMIT (SELECT, WHERE, ORDER BY, DISTINCT, LIKE, IN, BETWEEN, IS NULL)

-- @question 1.1
-- @text Names and cities of all customers who live in Hyderabad.
SELECT customer_name, city FROM customers WHERE city = 'Hyderabad';

-- @question 1.2
-- @text List active customers (is_active is true) whose segment is Gold or Platinum.
SELECT customer_id, customer_name, segment
FROM customers
WHERE is_active = true AND segment IN ('Gold', 'Platinum');

-- @question 1.3
-- @text List products with list_price from 100 to 200 inclusive, most expensive first.
-- @order 3
SELECT product_id, product_name, list_price
FROM products
WHERE list_price BETWEEN 100 AND 200
ORDER BY list_price DESC;

-- @question 1.4
-- @text Which distinct order statuses exist?
SELECT DISTINCT status FROM orders;

-- @question 1.5
-- @text Customers with no email on file.
SELECT customer_id, customer_name FROM customers WHERE email IS NULL;

-- @question 1.6
-- @text Show the name and price of the 10 most expensive products, highest price first.
-- @order 2
SELECT product_name, list_price FROM products ORDER BY list_price DESC LIMIT 10;

-- @question 1.7
-- @text Show 20 orders from the web or mobile_app channel whose status is not cancelled.
SELECT order_id, channel, status
FROM orders
WHERE channel IN ('web', 'mobile_app') AND status <> 'cancelled'
LIMIT 20;

-- @question 1.8
-- @text Products whose name starts with Books.
SELECT product_id, product_name FROM products WHERE product_name LIKE 'Books%';

-- @question 1.9
-- @text Show 10 orders whose discount_pct is missing (NULL, which is not the same as 0).
SELECT order_id, discount_pct FROM orders WHERE discount_pct IS NULL LIMIT 10;

-- @section LEVEL 2: EXPRESSIONS, CASE, STRINGS, NULL HANDLING, CASTING

-- @question 2.1
-- @text For 10 order items, show the line total (quantity times unit_price).
SELECT order_id, line_no, quantity, unit_price, ROUND(quantity * unit_price, 2) AS line_total
FROM order_items
LIMIT 10;

-- @question 2.2
-- @text For 10 products, show margin (list_price - cost_price) and margin as a percent of list_price.
SELECT product_id, list_price, cost_price,
       ROUND(list_price - cost_price, 2) AS margin,
       ROUND(100.0 * (list_price - cost_price) / list_price, 1) AS margin_pct
FROM products
LIMIT 10;

-- @question 2.3
-- @text For 10 products, label list_price: 'budget' below 50, 'mid' from 50 to below 200, 'premium' 200 and up.
SELECT product_id, list_price,
       CASE WHEN list_price < 50 THEN 'budget'
            WHEN list_price < 200 THEN 'mid'
            ELSE 'premium' END AS price_tier
FROM products
LIMIT 10;

-- @question 2.4
-- @text For 10 customers, show the name and a cleaned copy: trimmed, then Proper Case.
SELECT customer_name, initcap(lower(trim(customer_name))) AS clean_name
FROM customers
LIMIT 10;

-- @question 2.5
-- @text For 10 customers with an email, split the lower-cased email into username (before @) and domain (after @).
SELECT email,
       substring_index(lower(email), '@', 1) AS username,
       substring_index(lower(email), '@', -1) AS domain
FROM customers
WHERE email IS NOT NULL
LIMIT 10;

-- @question 2.6
-- @text For 10 orders, replace a NULL discount_pct with 0 and compute price_multiplier = (100 - discount) / 100.
SELECT order_id, discount_pct,
       COALESCE(discount_pct, 0) AS discount_filled,
       (100 - COALESCE(discount_pct, 0)) / 100.0 AS price_multiplier
FROM orders
LIMIT 10;

-- @question 2.7
-- @text For 5 products, compute margin percent of list_price, using NULLIF to protect against divide-by-zero.
SELECT product_id,
       ROUND(100.0 * (list_price - cost_price) / NULLIF(list_price, 0), 1) AS margin_pct
FROM products
LIMIT 5;

-- @question 2.8
-- @text For 5 orders, cast order_id to text, order_ts to date and discount_pct to double; also cast '2026-01-05' to a date.
SELECT CAST(order_id AS STRING) AS order_id_text,
       CAST(order_ts AS DATE) AS order_date,
       CAST(discount_pct AS DOUBLE) AS discount_double,
       CAST('2026-01-05' AS DATE) AS literal_date
FROM orders
LIMIT 5;

-- @question 2.9
-- @text For 5 orders, build a code like ORD-000123 (order_id padded to 6 digits).
SELECT order_id, concat('ORD-', lpad(CAST(order_id AS STRING), 6, '0')) AS order_code
FROM orders
LIMIT 5;

-- @question 2.10
-- @text For 10 customers with an email shaped first.last..., extract the last name with a regular expression (lower case).
SELECT email, regexp_extract(lower(email), '^([a-z]+)[.]([a-z]+)', 2) AS last_name
FROM customers
WHERE email IS NOT NULL
LIMIT 10;

-- @section LEVEL 3: AGGREGATION (COUNT, SUM, AVG, MIN, MAX, GROUP BY, HAVING, conditional aggregation)

-- @question 3.1
-- @text How many orders per status, biggest first?
-- @order 2
SELECT status, COUNT(*) AS orders
FROM orders
GROUP BY status
ORDER BY orders DESC;

-- @question 3.2
-- @text Over all order items: total revenue, average line total, smallest and largest line total.
SELECT ROUND(SUM(quantity * unit_price), 2) AS revenue,
       ROUND(AVG(quantity * unit_price), 2) AS avg_line,
       MIN(quantity * unit_price) AS min_line,
       MAX(quantity * unit_price) AS max_line
FROM order_items;

-- @question 3.3
-- @text List cities with at least 500 customers, with their customer counts.
SELECT city, COUNT(*) AS customers
FROM customers
GROUP BY city
HAVING COUNT(*) >= 500
ORDER BY customers DESC;

-- @question 3.4
-- @text Product count and average price per category, highest average first.
-- @order 3
SELECT category, COUNT(*) AS products, ROUND(AVG(list_price), 2) AS avg_price
FROM products
GROUP BY category
ORDER BY avg_price DESC;

-- @question 3.5
-- @text From customers, count: all rows, rows with an email, rows without one, distinct cities and distinct segments.
SELECT COUNT(*) AS all_rows,
       COUNT(email) AS rows_with_email,
       COUNT(*) - COUNT(email) AS rows_without_email,
       COUNT(DISTINCT city) AS distinct_cities,
       COUNT(DISTINCT segment) AS distinct_segments
FROM customers;

-- @question 3.6
-- @text Per channel: all orders, delivered orders, and the percent of orders cancelled.
SELECT channel,
       COUNT(*) AS orders,
       SUM(CASE WHEN status = 'delivered' THEN 1 ELSE 0 END) AS delivered,
       ROUND(100.0 * SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) / COUNT(*), 2) AS cancel_pct
FROM orders
GROUP BY channel
ORDER BY cancel_pct DESC;

-- @question 3.7
-- @text Per channel, count returned orders twice: once with COUNT_IF and once with COUNT(*) FILTER.
SELECT channel,
       COUNT_IF(status = 'returned') AS returned_a,
       COUNT(*) FILTER (WHERE status = 'returned') AS returned_b
FROM orders
GROUP BY channel;

-- @question 3.8
-- @text Count orders for every channel and status combination, sorted by channel then count (high to low).
SELECT channel, status, COUNT(*) AS orders
FROM orders
GROUP BY channel, status
ORDER BY channel, orders DESC;

-- @question 3.9
-- @text Find event_ids that appear more than once in web_events, with how many copies (top 10, most copies first).
SELECT event_id, COUNT(*) AS copies
FROM web_events
GROUP BY event_id
HAVING COUNT(*) > 1
ORDER BY copies DESC, event_id
LIMIT 10;

-- @question 3.10
-- @text Per calendar year: distinct customers who ordered, and total orders.
SELECT year(order_ts) AS yr, COUNT(DISTINCT customer_id) AS buyers, COUNT(*) AS orders
FROM orders
GROUP BY year(order_ts)
ORDER BY yr;

-- @section LEVEL 4: DATES AND TIMESTAMPS
-- @note Key functions: year month day hour dayofweek date_format date_trunc trunc datediff date_add
-- @note date_sub add_months months_between last_day next_day to_date to_timestamp make_date
-- @note unix_timestamp from_unixtime from_utc_timestamp INTERVAL

-- @question 4.1
-- @text For 10 orders, break order_ts into year, month, day, hour, quarter, week, weekday number (1 = Sunday) and weekday name.
SELECT order_id, order_ts,
       year(order_ts) AS yr, month(order_ts) AS mon, dayofmonth(order_ts) AS dom,
       hour(order_ts) AS hr, quarter(order_ts) AS qtr, weekofyear(order_ts) AS wk,
       dayofweek(order_ts) AS dow_sun_is_1, date_format(order_ts, 'EEEE') AS day_name
FROM orders
LIMIT 10;

-- @question 4.2
-- @text Count orders per month, labelling each month as text like 2026-03, oldest first.
SELECT date_format(order_ts, 'yyyy-MM') AS order_month, COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1;

-- @question 4.3
-- @text Count orders per month, keeping the month as a real date (first day of the month), oldest first.
SELECT CAST(date_trunc('month', order_ts) AS DATE) AS month_start, COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1;

-- @question 4.4
-- @text Count the orders placed in July, August and September 2026.
SELECT COUNT(*) AS q3_orders
FROM orders
WHERE order_ts >= '2026-07-01' AND order_ts < '2026-10-01';

-- @question 4.5
-- @text Count orders placed in the 30 days that end on 2026-11-23 (that day included).
SELECT COUNT(*) AS last_30_days
FROM orders
WHERE order_ts >= date_sub(DATE'2026-11-23', 29)
  AND order_ts <  date_add(DATE'2026-11-23', 1);

-- @question 4.6
-- @text Per channel, for shipped orders: average and maximum days from order date to ship date.
SELECT channel,
       ROUND(AVG(datediff(ship_date, CAST(order_ts AS DATE))), 2) AS avg_days_to_ship,
       MAX(datediff(ship_date, CAST(order_ts AS DATE))) AS max_days_to_ship
FROM orders
WHERE ship_date IS NOT NULL
GROUP BY channel;

-- @question 4.7
-- @text Of orders that have a delivery date, what percent arrived within 5 days of shipping?
SELECT ROUND(100.0 * COUNT_IF(datediff(delivery_date, ship_date) <= 5) / COUNT(*), 2) AS pct_within_5_days
FROM orders
WHERE delivery_date IS NOT NULL;

-- @question 4.8
-- @text For 10 orders: order date, date 12 months later, last day of that month, next Monday, and date plus 7 days.
SELECT order_id,
       CAST(order_ts AS DATE) AS order_date,
       add_months(CAST(order_ts AS DATE), 12) AS warranty_end,
       last_day(CAST(order_ts AS DATE)) AS month_end,
       next_day(CAST(order_ts AS DATE), 'Mon') AS next_monday,
       date_add(CAST(order_ts AS DATE), 7) AS plus_7_days
FROM orders
LIMIT 10;

-- @question 4.9
-- @text For 10 customers: account age on 2026-11-23 in days and in whole months.
SELECT customer_id, signup_date,
       datediff(DATE'2026-11-23', signup_date) AS age_days,
       CAST(floor(months_between(DATE'2026-11-23', signup_date)) AS INT) AS age_months
FROM customers
LIMIT 10;

-- @question 4.10
-- @text Count customers by tenure on 2026-11-23: '0-6 months', '6-12 months', '1-2 years', '2+ years', youngest group first.
SELECT CASE WHEN months_between(DATE'2026-11-23', signup_date) < 6 THEN '0-6 months'
            WHEN months_between(DATE'2026-11-23', signup_date) < 12 THEN '6-12 months'
            WHEN months_between(DATE'2026-11-23', signup_date) < 24 THEN '1-2 years'
            ELSE '2+ years' END AS tenure,
       COUNT(*) AS customers
FROM customers
GROUP BY 1
ORDER BY MIN(signup_date) DESC;

-- @question 4.11
-- @text For 10 web events: the timestamp, plus 30 minutes, minus 1 day, the date, and the timestamp truncated to the hour.
SELECT event_ts,
       event_ts + INTERVAL 30 MINUTES AS plus_30_min,
       event_ts - INTERVAL 1 DAY AS minus_1_day,
       CAST(event_ts AS DATE) AS event_date,
       date_trunc('hour', event_ts) AS hour_bucket
FROM web_events
LIMIT 10;

-- @question 4.12
-- @text Return one row: parse '15/03/2026' as a date and '2026-03-15 14:30:00' as a timestamp, build 15 March 2026 with make_date, get the epoch seconds of 2026-03-15 14:30:00, turn epoch 1773585000 into text, and format 2026-03-15 as '15 Mar 2026'.
SELECT to_date('15/03/2026', 'dd/MM/yyyy') AS parsed_date,
       to_timestamp('2026-03-15 14:30:00') AS parsed_ts,
       make_date(2026, 3, 15) AS built_date,
       unix_timestamp(TIMESTAMP'2026-03-15 14:30:00') AS epoch_seconds,
       from_unixtime(1773585000) AS epoch_to_text,
       date_format(DATE'2026-03-15', 'dd MMM yyyy') AS pretty;

-- @question 4.13
-- @text For logged-in users (user_id not NULL): first event, last event and days between them. Show the 10 longest spans.
-- @ties 4
SELECT user_id, MIN(event_ts) AS first_ts, MAX(event_ts) AS last_ts,
       ROUND((unix_timestamp(MAX(event_ts)) - unix_timestamp(MIN(event_ts))) / 86400, 1) AS span_days
FROM web_events
WHERE user_id IS NOT NULL
GROUP BY user_id
ORDER BY span_days DESC
LIMIT 10;

-- @question 4.14
-- @text Split orders into 'weekend' and 'weekday': total orders and average orders per calendar day that had orders.
SELECT CASE WHEN dayofweek(order_ts) IN (1, 7) THEN 'weekend' ELSE 'weekday' END AS day_type,
       COUNT(*) AS orders,
       ROUND(COUNT(*) / COUNT(DISTINCT CAST(order_ts AS DATE)), 1) AS orders_per_day
FROM orders
GROUP BY 1;

-- @question 4.15
-- @text Timestamps are stored in UTC. Count orders by hour of day in India time.
SELECT hour(from_utc_timestamp(order_ts, 'Asia/Kolkata')) AS ist_hour, COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1;

-- @question 4.16
-- @text Orders per Indian fiscal year (April to March). Label by the year in which it starts.
SELECT CASE WHEN month(order_ts) >= 4 THEN year(order_ts) ELSE year(order_ts) - 1 END AS fiscal_year_start,
       COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1;

-- @question 4.17
-- @text Count orders per week (week starts Monday). Show the 10 most recent weeks.
SELECT CAST(date_trunc('week', order_ts) AS DATE) AS week_start, COUNT(*) AS orders
FROM orders
GROUP BY 1
ORDER BY 1 DESC
LIMIT 10;

-- @section LEVEL 5: JOINS

-- @question 5.1
-- @text Each order with the customer name (inner join).
SELECT o.order_id, c.customer_name, o.status
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
LIMIT 10;

-- @question 5.2
-- @text Orders per city.
SELECT c.city, COUNT(*) AS orders
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
GROUP BY c.city
ORDER BY orders DESC;

-- @question 5.3
-- @text Every customer with their order count, including zero. Show the 10 with the fewest orders.
SELECT c.customer_id, c.customer_name, COUNT(o.order_id) AS orders
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id
GROUP BY c.customer_id, c.customer_name
ORDER BY orders ASC, c.customer_id
LIMIT 10;

-- @question 5.4
-- @text (classic) Count the customers who have never placed an order.
SELECT COUNT(*) AS never_ordered_leftjoin
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id
WHERE o.order_id IS NULL;
SELECT COUNT(*) AS never_ordered_not_exists
FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id);
SELECT COUNT(*) AS never_ordered_anti
FROM customers c
LEFT ANTI JOIN orders o ON o.customer_id = c.customer_id;

-- @question 5.5
-- @text Find customer_ids in orders that do not exist in customers, with their order counts. Show the 10 largest.
-- @ties 2
SELECT o.customer_id, COUNT(*) AS orphan_orders
FROM orders o
LEFT ANTI JOIN customers c ON o.customer_id = c.customer_id
GROUP BY o.customer_id
ORDER BY orphan_orders DESC
LIMIT 10;

-- @question 5.6
-- @text Count customers who have at least one delivered order, counting each customer once.
SELECT COUNT(*) AS customers_with_delivered
FROM customers c
LEFT SEMI JOIN orders o ON o.customer_id = c.customer_id AND o.status = 'delivered';

-- @question 5.7
-- @text Revenue per product category and order year, excluding cancelled and refunded orders.
SELECT p.category, year(o.order_ts) AS yr, ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM order_items i
JOIN orders o ON o.order_id = i.order_id
JOIN products p ON p.product_id = i.product_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY p.category, year(o.order_ts)
ORDER BY p.category, yr;

-- @question 5.8
-- @text Top 10 customers by revenue, excluding cancelled and refunded orders.
SELECT c.customer_id, c.customer_name, ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM customers c
JOIN orders o ON o.customer_id = c.customer_id
JOIN order_items i ON i.order_id = o.order_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY c.customer_id, c.customer_name
ORDER BY revenue DESC
LIMIT 10;

-- @question 5.9
-- @text Find employees who earn more than their manager, largest salary gap first (top 10).
-- @ties 2-4
SELECT e.emp_name, e.salary, m.emp_name AS manager_name, m.salary AS manager_salary
FROM employees e
JOIN employees m ON e.manager_id = m.emp_id
WHERE e.salary > m.salary
ORDER BY e.salary - m.salary DESC
LIMIT 10;

-- @question 5.10
-- @text Show employee 250 with their manager, manager's manager and the level above that (NULL if none).
SELECT e.emp_id, e.emp_name, m1.emp_name AS manager_1, m2.emp_name AS manager_2, m3.emp_name AS manager_3
FROM employees e
LEFT JOIN employees m1 ON e.manager_id = m1.emp_id
LEFT JOIN employees m2 ON m1.manager_id = m2.emp_id
LEFT JOIN employees m3 ON m2.manager_id = m3.emp_id
WHERE e.emp_id = 250;

-- @question 5.11
-- @text Who are the top 10 referrers? Self join customers on referrer_id.
SELECT r.customer_id AS referrer_id, r.customer_name AS referrer_name, COUNT(*) AS referred_customers
FROM customers c
JOIN customers r ON c.referrer_id = r.customer_id
GROUP BY r.customer_id, r.customer_name
ORDER BY referred_customers DESC, r.customer_id
LIMIT 10;

-- @question 5.12
-- @text Order counts for every customer segment and channel combination, including combinations with zero orders.
WITH seg AS (SELECT DISTINCT segment FROM customers),
     ch AS (SELECT DISTINCT channel FROM orders),
     cnt AS (SELECT c.segment, o.channel, COUNT(*) AS orders
             FROM orders o JOIN customers c ON o.customer_id = c.customer_id
             GROUP BY c.segment, o.channel)
SELECT seg.segment, ch.channel, COALESCE(cnt.orders, 0) AS orders
FROM seg
CROSS JOIN ch
LEFT JOIN cnt ON cnt.segment = seg.segment AND cnt.channel = ch.channel
ORDER BY seg.segment, ch.channel;

-- @question 5.13
-- @text Pairs of employees in the same department with the same salary, each pair once (lower emp_id first).
-- @ties 1,4
SELECT a.dept, a.emp_name AS emp_a, b.emp_name AS emp_b, a.salary
FROM employees a
JOIN employees b ON a.dept = b.dept AND a.salary = b.salary AND a.emp_id < b.emp_id
ORDER BY a.dept, a.salary
LIMIT 10;

-- @section LEVEL 6: SUBQUERIES, CTEs, SET OPERATIONS

-- @question 6.1
-- @text Products priced above the average price (scalar subquery).
SELECT product_id, product_name, list_price
FROM products
WHERE list_price > (SELECT AVG(list_price) FROM products)
ORDER BY list_price
LIMIT 10;

-- @question 6.2
-- @text Customers who have at least one cancelled order (IN subquery).
SELECT customer_id, customer_name
FROM customers
WHERE customer_id IN (SELECT customer_id FROM orders WHERE status = 'cancelled')
LIMIT 10;

-- @question 6.3
-- @text Employees who earn more than their own department's average (correlated subquery).
-- @ties 2,3
SELECT emp_name, dept, salary
FROM employees e
WHERE salary > (SELECT AVG(salary) FROM employees x WHERE x.dept = e.dept)
ORDER BY dept, salary DESC
LIMIT 15;

-- @question 6.4
-- @text Customers with an order in 2026 (EXISTS).
SELECT COUNT(*) AS customers_active_2026
FROM customers c
WHERE EXISTS (SELECT 1 FROM orders o
              WHERE o.customer_id = c.customer_id AND o.order_ts >= '2026-01-01');

-- @question 6.5
-- @text CTE: build order totals first, then average order value per channel.
WITH order_totals AS (
  SELECT order_id, SUM(quantity * unit_price) AS order_total
  FROM order_items
  GROUP BY order_id
)
SELECT o.channel, COUNT(*) AS orders, ROUND(AVG(t.order_total), 2) AS avg_order_value
FROM orders o
JOIN order_totals t ON t.order_id = o.order_id
GROUP BY o.channel
ORDER BY avg_order_value DESC;

-- @question 6.6
-- @text Customers whose total spend (excluding cancelled and refunded orders) is above 3 times the average customer spend.
WITH order_totals AS (
  SELECT order_id, SUM(quantity * unit_price) AS order_total FROM order_items GROUP BY order_id
),
customer_spend AS (
  SELECT o.customer_id, SUM(t.order_total) AS spend
  FROM orders o JOIN order_totals t ON t.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY o.customer_id
)
SELECT customer_id, ROUND(spend, 2) AS spend
FROM customer_spend
WHERE spend > 3 * (SELECT AVG(spend) FROM customer_spend)
ORDER BY spend DESC
LIMIT 10;

-- @question 6.7
-- @text Stack daily order counts (source 'order') and daily web event counts (source 'event'). Show the 10 latest rows.
SELECT 'order' AS source, CAST(order_ts AS DATE) AS d, COUNT(*) AS n FROM orders GROUP BY 2
UNION ALL
SELECT 'event', CAST(event_ts AS DATE), COUNT(*) FROM web_events GROUP BY 2
ORDER BY d DESC, source
LIMIT 10;

-- @question 6.8
-- @text Stack the segment column of customers with itself. Count the rows with UNION ALL (part 1), then with UNION (part 2).
-- @parts 1 2
SELECT COUNT(*) AS union_all_rows
FROM (SELECT segment FROM customers UNION ALL SELECT segment FROM customers) t;
SELECT COUNT(*) AS union_rows
FROM (SELECT segment FROM customers UNION SELECT segment FROM customers) t;

-- @question 6.9
-- @text Count logged-in web users who never ordered (part 1), then those who both browsed and ordered (part 2).
-- @parts 1 2
SELECT COUNT(*) AS browsers_without_orders
FROM (SELECT DISTINCT user_id FROM web_events WHERE user_id IS NOT NULL
      EXCEPT
      SELECT DISTINCT customer_id FROM orders) t;
SELECT COUNT(*) AS browsers_and_buyers
FROM (SELECT DISTINCT user_id FROM web_events WHERE user_id IS NOT NULL
      INTERSECT
      SELECT DISTINCT customer_id FROM orders) t;

-- @question 6.10
-- @text (classic) Count customers who never referred anyone. Beware: NOT IN returns 0 here because referrer_id has NULLs.
SELECT COUNT(*) AS wrong_answer
FROM customers
WHERE customer_id NOT IN (SELECT referrer_id FROM customers);
SELECT COUNT(*) AS customers_who_never_referred
FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM customers r WHERE r.referrer_id = c.customer_id);

-- @section LEVEL 7: DATA MANIPULATION AND CLEANING
-- @note Part A transforms messy values (strings, dates, JSON, arrays, pivot).
-- @note Part B creates and loads tables (CTAS, INSERT).
-- @note UPDATE, DELETE and MERGE need a Delta or Iceberg table, see the template in Level 11.

-- @question 7.1
-- @text For 10 raw signups, clean full_name: trim, collapse repeated spaces, Proper Case.
SELECT raw_id, full_name,
       initcap(regexp_replace(trim(lower(full_name)), '[ ]+', ' ')) AS clean_name
FROM raw_signups
LIMIT 10;

-- @question 7.2
-- @text For 10 raw signups, keep only digits of phone, take the last 10, and also build +91 followed by them.
SELECT phone,
       right(regexp_replace(phone, '[^0-9]', ''), 10) AS phone_10,
       concat('+91', right(regexp_replace(phone, '[^0-9]', ''), 10)) AS phone_e164
FROM raw_signups
LIMIT 10;

-- @question 7.3
-- @text (classic) For 10 rows, parse signup_date_str, which uses yyyy-MM-dd, dd/MM/yyyy or 'MMM d, yyyy'.
SELECT signup_date_str,
       CASE WHEN signup_date_str RLIKE '^[0-9]{4}-' THEN to_date(signup_date_str, 'yyyy-MM-dd')
            WHEN signup_date_str RLIKE '^[0-9]{2}/' THEN to_date(signup_date_str, 'dd/MM/yyyy')
            ELSE to_date(signup_date_str, 'MMM d, yyyy') END AS signup_date
FROM raw_signups
LIMIT 10;

-- @question 7.4
-- @text Total amount_str (text like 1,234.50) across all raw signups.
SELECT ROUND(SUM(CAST(regexp_replace(amount_str, ',', '') AS DECIMAL(12, 2))), 2) AS total_amount
FROM raw_signups;

-- @question 7.5
-- @text Show 10 rows of one tag per row: split the comma separated tags, trim them, skip NULL tags.
SELECT raw_id, trim(tag) AS tag
FROM raw_signups
LATERAL VIEW explode(split(tags, ',')) t AS tag
WHERE tags IS NOT NULL
LIMIT 10;

-- @question 7.6
-- @text Most common tags.
SELECT trim(tag) AS tag, COUNT(*) AS uses
FROM raw_signups
LATERAL VIEW explode(split(tags, ',')) t AS tag
WHERE tags IS NOT NULL
GROUP BY trim(tag)
ORDER BY uses DESC;

-- @question 7.7
-- @text Roll rows back up: the distinct channels each customer has used, as one sorted text value.
SELECT customer_id, concat_ws(',', sort_array(collect_set(channel))) AS channels_used
FROM orders
GROUP BY customer_id
ORDER BY customer_id
LIMIT 10;

-- @question 7.8
-- @text For 10 web events, read utm_source and value (as a number) out of the JSON text in properties.
-- @parts 1
SELECT event_id,
       get_json_object(properties, '$.utm_source') AS utm_source,
       CAST(get_json_object(properties, '$.value') AS DOUBLE) AS value
FROM web_events
LIMIT 10;
SELECT event_id, p.utm_source, p.device, p.value
FROM (SELECT event_id, from_json(properties, 'utm_source STRING, device STRING, value DOUBLE') AS p
      FROM web_events) t
LIMIT 10;

-- @question 7.9
-- @text Pivot: one row per channel with columns counting delivered, cancelled and returned orders.
SELECT *
FROM (SELECT channel, status, order_id FROM orders)
PIVOT (COUNT(order_id) FOR status IN ('delivered', 'cancelled', 'returned'))
ORDER BY channel;

-- @question 7.10
-- @text Unpivot columns back into rows with stack.
WITH p AS (
  SELECT * FROM (SELECT channel, status, order_id FROM orders)
  PIVOT (COUNT(order_id) FOR status IN ('delivered', 'cancelled', 'returned'))
)
SELECT channel, stack(3, 'delivered', delivered, 'cancelled', cancelled, 'returned', returned) AS (status, n)
FROM p
ORDER BY channel, status;

-- @question 7.11
-- @text Arrays and higher-order functions: transform, filter, aggregate, exists.
SELECT transform(array(1, 2, 3, 4), x -> x * 10) AS times_ten,
       filter(array(1, 2, 3, 4), x -> x % 2 = 0) AS evens,
       aggregate(array(1, 2, 3, 4), 0, (acc, x) -> acc + x) AS total,
       exists(array(1, 2, 3), x -> x > 2) AS has_big;

-- @question 7.12
-- @text Count orders whose basket has both product 1 and product 2, and the number of distinct products in the biggest such basket.
WITH baskets AS (
  SELECT order_id, collect_set(product_id) AS products FROM order_items GROUP BY order_id
)
SELECT COUNT(*) AS orders_with_both, MAX(size(products)) AS biggest_basket
FROM baskets
WHERE array_contains(products, 1) AND array_contains(products, 2);

-- @question 7.13
-- @text Use try_cast to turn 'abc' and '42' into integers without failing.
SELECT try_cast('abc' AS INT) AS bad_value, try_cast('42' AS INT) AS good_value;

-- @question 7.14
-- @text Make a temporary view order_totals (order_id, total of quantity * unit_price), then show the 5 largest orders.
CREATE OR REPLACE TEMP VIEW order_totals AS
SELECT order_id, SUM(quantity * unit_price) AS order_total
FROM order_items
GROUP BY order_id;
SELECT * FROM order_totals ORDER BY order_total DESC LIMIT 5;

-- @question 7.15
-- @text Practise CREATE TABLE AS, INSERT and rebuild on gold_daily_sales (see :answer). The graded result is the final row count.
DROP TABLE IF EXISTS gold_daily_sales;
CREATE TABLE gold_daily_sales USING parquet AS
SELECT CAST(o.order_ts AS DATE) AS sale_date, o.channel,
       COUNT(DISTINCT o.order_id) AS orders,
       ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM orders o
JOIN order_items i ON i.order_id = o.order_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY CAST(o.order_ts AS DATE), o.channel;
SELECT COUNT(*) AS rows_in_table FROM gold_daily_sales;
INSERT INTO gold_daily_sales VALUES (DATE'2026-11-24', 'web', 0, 0.0);
-- Re-running a load must not double count. INSERT OVERWRITE replaces the table with the query result.
INSERT OVERWRITE TABLE gold_daily_sales
SELECT CAST(o.order_ts AS DATE) AS sale_date, o.channel,
       COUNT(DISTINCT o.order_id) AS orders,
       ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM orders o
JOIN order_items i ON i.order_id = o.order_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY CAST(o.order_ts AS DATE), o.channel;
SELECT COUNT(*) AS rows_after_rebuild FROM gold_daily_sales;

-- @section LEVEL 8: WINDOW FUNCTIONS
-- @note Shape: function() OVER (PARTITION BY group ORDER BY sort ROWS BETWEEN ... AND ...)
-- @note Windows keep every row, GROUP BY collapses rows. Windows run after WHERE and GROUP BY.

-- @question 8.1
-- @text Number each customer's orders in time order.
SELECT customer_id, order_id, order_ts,
       ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS order_number
FROM orders
ORDER BY customer_id, order_number
LIMIT 15;

-- @question 8.2
-- @text (classic) Latest order per customer. Always add a tiebreaker to the ORDER BY.
WITH ranked AS (
  SELECT o.*, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC, order_id DESC) AS rn
  FROM orders o
)
SELECT order_id, customer_id, order_ts, status
FROM ranked
WHERE rn = 1
ORDER BY customer_id
LIMIT 15;

-- @question 8.3
-- @text (classic) Top 3 products by revenue within each category (all order items).
WITH rev AS (
  SELECT p.category, p.product_id, SUM(i.quantity * i.unit_price) AS revenue
  FROM order_items i
  JOIN products p ON p.product_id = i.product_id
  GROUP BY p.category, p.product_id
),
ranked AS (
  SELECT category, product_id, revenue,
         DENSE_RANK() OVER (PARTITION BY category ORDER BY revenue DESC) AS rnk
  FROM rev
)
SELECT category, product_id, ROUND(revenue, 2) AS revenue, rnk
FROM ranked
WHERE rnk <= 3
ORDER BY category, rnk;

-- @question 8.4
-- @text Per department, rank employees by salary (high first) with ROW_NUMBER, RANK and DENSE_RANK. Show 30 rows.
-- @ignore 4
SELECT dept, emp_name, salary,
       ROW_NUMBER() OVER w AS row_num,
       RANK() OVER w AS rnk,
       DENSE_RANK() OVER w AS dense_rnk
FROM employees
WINDOW w AS (PARTITION BY dept ORDER BY salary DESC)
ORDER BY dept, salary DESC, emp_name
LIMIT 30;

-- @question 8.5
-- @text (classic) Second highest salary in each department.
SELECT DISTINCT dept, salary
FROM (SELECT dept, salary, DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS r
      FROM employees) t
WHERE r = 2
ORDER BY dept;

-- @question 8.6
-- @text Daily revenue and its running total, excluding cancelled and refunded orders.
WITH daily AS (
  SELECT CAST(o.order_ts AS DATE) AS d, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY CAST(o.order_ts AS DATE)
)
SELECT d, ROUND(revenue, 2) AS revenue,
       ROUND(SUM(revenue) OVER (ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS running_revenue
FROM daily
ORDER BY d
LIMIT 15;

-- @question 8.7
-- @text (classic) Days since the customer's previous order using LAG.
WITH o AS (
  SELECT customer_id, order_id, CAST(order_ts AS DATE) AS order_date,
         LAG(CAST(order_ts AS DATE)) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS prev_order_date
  FROM orders
  WHERE status <> 'cancelled'
)
SELECT customer_id, order_id, order_date, prev_order_date,
       datediff(order_date, prev_order_date) AS days_since_previous
FROM o
ORDER BY customer_id, order_date
LIMIT 15;

-- @question 8.8
-- @text (classic) Monthly revenue and percent growth on the previous month, excluding cancelled and refunded orders.
WITH monthly AS (
  SELECT CAST(date_trunc('month', o.order_ts) AS DATE) AS month_start,
         SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY 1
)
SELECT month_start, ROUND(revenue, 2) AS revenue,
       ROUND(LAG(revenue) OVER (ORDER BY month_start), 2) AS prev_revenue,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY month_start))
             / LAG(revenue) OVER (ORDER BY month_start), 2) AS mom_growth_pct
FROM monthly
ORDER BY month_start;

-- @question 8.9
-- @text Share of total: each category's percent of all revenue.
WITH cat AS (
  SELECT p.category, SUM(i.quantity * i.unit_price) AS revenue
  FROM order_items i JOIN products p ON p.product_id = i.product_id
  GROUP BY p.category
)
SELECT category, ROUND(revenue, 2) AS revenue,
       ROUND(100.0 * revenue / SUM(revenue) OVER (), 2) AS pct_of_total
FROM cat
ORDER BY revenue DESC;

-- @question 8.10
-- @text Daily revenue with two 7-day moving averages: the last 7 rows, and the last 7 calendar days (excluding cancelled and refunded).
WITH daily AS (
  SELECT CAST(o.order_ts AS DATE) AS d, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY CAST(o.order_ts AS DATE)
)
SELECT d, ROUND(revenue, 2) AS revenue,
       ROUND(AVG(revenue) OVER (ORDER BY d ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS ma7_rows,
       ROUND(AVG(revenue) OVER (ORDER BY unix_date(d) RANGE BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS ma7_days
FROM daily
ORDER BY d DESC
LIMIT 10;

-- @question 8.11
-- @text Split buyers into 4 spend quartiles (excluding cancelled and refunded) and summarise each quartile.
WITH spend AS (
  SELECT o.customer_id, SUM(i.quantity * i.unit_price) AS spend
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY o.customer_id
),
q AS (SELECT customer_id, spend, NTILE(4) OVER (ORDER BY spend) AS quartile FROM spend)
SELECT quartile, COUNT(*) AS customers, ROUND(MIN(spend), 2) AS min_spend, ROUND(MAX(spend), 2) AS max_spend
FROM q
GROUP BY quartile
ORDER BY quartile;

-- @question 8.12
-- @text FIRST_VALUE and LAST_VALUE: first and latest channel per customer. LAST_VALUE needs an explicit full frame, otherwise it only sees up to the current row.
SELECT DISTINCT customer_id,
       FIRST_VALUE(channel) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS first_channel,
       LAST_VALUE(channel) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id
                                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS latest_channel
FROM orders
ORDER BY customer_id
LIMIT 15;

-- @question 8.13
-- @text Each employee's salary minus department average, and percent rank within the department. Show 15 rows.
-- @ties 1,3
SELECT dept, emp_name, salary,
       ROUND(salary - AVG(salary) OVER (PARTITION BY dept), 0) AS diff_from_dept_avg,
       ROUND(PERCENT_RANK() OVER (PARTITION BY dept ORDER BY salary), 2) AS pct_rank
FROM employees
ORDER BY dept, salary DESC
LIMIT 15;

-- @section LEVEL 9: TIME SERIES AND CALENDAR WORK (advanced dates)

-- @question 9.1
-- @text Generate one row per date from 1 to 10 November 2026.
SELECT explode(sequence(DATE'2026-11-01', DATE'2026-11-10', INTERVAL 1 DAY)) AS d;

-- @question 9.2
-- @text (classic) Returned orders per day from 2026-10-01 to 2026-11-23, showing 0 on days with none.
WITH cal AS (SELECT explode(sequence(DATE'2026-10-01', DATE'2026-11-23', INTERVAL 1 DAY)) AS d),
     ret AS (SELECT CAST(order_ts AS DATE) AS d, COUNT(*) AS returns
             FROM orders WHERE status = 'returned' GROUP BY CAST(order_ts AS DATE))
SELECT cal.d, COALESCE(ret.returns, 0) AS returns
FROM cal
LEFT JOIN ret ON cal.d = ret.d
ORDER BY cal.d;

-- @question 9.3
-- @text Month spine: orders per month for every month from 2024-01 to 2026-11.
WITH months AS (SELECT explode(sequence(DATE'2024-01-01', DATE'2026-11-01', INTERVAL 1 MONTH)) AS month_start),
     m AS (SELECT CAST(date_trunc('month', order_ts) AS DATE) AS month_start, COUNT(*) AS orders
           FROM orders GROUP BY 1)
SELECT months.month_start, COALESCE(m.orders, 0) AS orders
FROM months
LEFT JOIN m ON m.month_start = months.month_start
ORDER BY months.month_start;

-- @question 9.4
-- @text For each day, total revenue of the 30 days ending that day (excluding cancelled and refunded), using a self range join.
WITH daily AS (
  SELECT CAST(o.order_ts AS DATE) AS d, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY CAST(o.order_ts AS DATE)
)
SELECT a.d, ROUND(SUM(b.revenue), 2) AS rolling_30d_revenue
FROM daily a
JOIN daily b ON b.d BETWEEN date_sub(a.d, 29) AND a.d
GROUP BY a.d
ORDER BY a.d DESC
LIMIT 10;

-- @question 9.5
-- @text Daily revenue and month-to-date total (excluding cancelled and refunded orders).
WITH daily AS (
  SELECT CAST(o.order_ts AS DATE) AS d, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY CAST(o.order_ts AS DATE)
)
SELECT d, ROUND(revenue, 2) AS revenue,
       ROUND(SUM(revenue) OVER (PARTITION BY date_trunc('month', d) ORDER BY d
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS month_to_date
FROM daily
ORDER BY d DESC
LIMIT 10;

-- @question 9.6
-- @text Monthly revenue next to the same month one year earlier, with percent change (excluding cancelled and refunded).
WITH monthly AS (
  SELECT CAST(date_trunc('month', o.order_ts) AS DATE) AS month_start,
         SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY 1
)
SELECT month_start, ROUND(revenue, 2) AS revenue,
       ROUND(LAG(revenue, 12) OVER (ORDER BY month_start), 2) AS same_month_last_year,
       ROUND(100.0 * (revenue - LAG(revenue, 12) OVER (ORDER BY month_start))
             / LAG(revenue, 12) OVER (ORDER BY month_start), 2) AS yoy_pct
FROM monthly
ORDER BY month_start DESC
LIMIT 12;

-- @question 9.7
-- @text For 15 delivered orders: calendar days from ship to delivery, and weekdays in that range (both ends included).
SELECT order_id, ship_date, delivery_date,
       datediff(delivery_date, ship_date) AS calendar_days,
       size(filter(sequence(ship_date, delivery_date), x -> dayofweek(x) NOT IN (1, 7))) AS weekdays_in_range
FROM orders
WHERE delivery_date IS NOT NULL AND delivery_date >= ship_date
LIMIT 15;

-- @question 9.8
-- @text (classic) Cohorts by first-order month: active customers for each number of months since then (ignore cancelled orders).
WITH first_orders AS (
  SELECT customer_id, date_trunc('month', MIN(order_ts)) AS cohort_month
  FROM orders WHERE status <> 'cancelled' GROUP BY customer_id
),
activity AS (
  SELECT DISTINCT customer_id, date_trunc('month', order_ts) AS active_month
  FROM orders WHERE status <> 'cancelled'
)
SELECT CAST(f.cohort_month AS DATE) AS cohort_month,
       CAST(months_between(a.active_month, f.cohort_month) AS INT) AS month_index,
       COUNT(DISTINCT a.customer_id) AS customers
FROM first_orders f
JOIN activity a ON a.customer_id = f.customer_id
GROUP BY 1, 2
ORDER BY 1, 2
LIMIT 20;

-- @question 9.9
-- @text Cohort retention percent relative to month 0 (ignore cancelled orders).
WITH first_orders AS (
  SELECT customer_id, date_trunc('month', MIN(order_ts)) AS cohort_month
  FROM orders WHERE status <> 'cancelled' GROUP BY customer_id
),
activity AS (
  SELECT DISTINCT customer_id, date_trunc('month', order_ts) AS active_month
  FROM orders WHERE status <> 'cancelled'
),
cohort AS (
  SELECT CAST(f.cohort_month AS DATE) AS cohort_month,
         CAST(months_between(a.active_month, f.cohort_month) AS INT) AS month_index,
         COUNT(DISTINCT a.customer_id) AS customers
  FROM first_orders f JOIN activity a ON a.customer_id = f.customer_id
  GROUP BY 1, 2
)
SELECT cohort_month, month_index, customers,
       ROUND(100.0 * customers / FIRST_VALUE(customers) OVER (PARTITION BY cohort_month ORDER BY month_index), 1) AS retention_pct
FROM cohort
ORDER BY cohort_month, month_index
LIMIT 20;

-- @section LEVEL 10: ADVANCED ANALYTICS PATTERNS

-- @question 10.1
-- @text (classic) Streaks of 2 or more consecutive active days per logged-in user, longest first.
-- @ties 4,1
WITH days AS (
  SELECT DISTINCT user_id, CAST(event_ts AS DATE) AS d
  FROM web_events WHERE user_id IS NOT NULL
),
numbered AS (
  SELECT user_id, d, date_sub(d, CAST(ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY d) AS INT)) AS grp
  FROM days
)
SELECT user_id, MIN(d) AS streak_start, MAX(d) AS streak_end, COUNT(*) AS streak_days
FROM numbered
GROUP BY user_id, grp
HAVING COUNT(*) >= 2
ORDER BY streak_days DESC, user_id
LIMIT 15;

-- @question 10.2
-- @text (classic) Sessionization: a new session starts after 30 minutes of inactivity. Pattern: LAG to see the previous event, CASE to flag a break, running SUM to number the sessions.
-- @ties 5,1
WITH ordered AS (
  SELECT user_id, event_ts,
         LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts) AS prev_ts
  FROM web_events
  WHERE user_id IS NOT NULL
),
flagged AS (
  SELECT user_id, event_ts,
         CASE WHEN prev_ts IS NULL OR unix_timestamp(event_ts) - unix_timestamp(prev_ts) > 1800
              THEN 1 ELSE 0 END AS new_session
  FROM ordered
),
sessions AS (
  SELECT user_id, event_ts,
         SUM(new_session) OVER (PARTITION BY user_id ORDER BY event_ts
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_no
  FROM flagged
)
SELECT user_id, session_no,
       MIN(event_ts) AS session_start, MAX(event_ts) AS session_end,
       COUNT(*) AS events,
       ROUND((unix_timestamp(MAX(event_ts)) - unix_timestamp(MIN(event_ts))) / 60.0, 1) AS minutes
FROM sessions
GROUP BY user_id, session_no
ORDER BY events DESC, user_id
LIMIT 15;

-- @question 10.3
-- @text (classic) Funnel: count users who reached view, then cart, checkout and purchase, each step after the previous one.
WITH steps AS (
  SELECT user_id,
         MIN(CASE WHEN event_type = 'page_view' THEN event_ts END) AS t_view,
         MIN(CASE WHEN event_type = 'add_to_cart' THEN event_ts END) AS t_cart,
         MIN(CASE WHEN event_type = 'checkout_start' THEN event_ts END) AS t_checkout,
         MIN(CASE WHEN event_type = 'purchase' THEN event_ts END) AS t_purchase
  FROM web_events
  WHERE user_id IS NOT NULL
  GROUP BY user_id
)
SELECT COUNT(t_view) AS viewed,
       COUNT(CASE WHEN t_cart > t_view THEN 1 END) AS carted,
       COUNT(CASE WHEN t_checkout > t_cart AND t_cart > t_view THEN 1 END) AS reached_checkout,
       COUNT(CASE WHEN t_purchase > t_checkout AND t_checkout > t_cart AND t_cart > t_view THEN 1 END) AS purchased
FROM steps;

-- @question 10.4
-- @text RFM for non-cancelled orders as of 2026-11-23: recency days, order count, spend, and a 1 to 5 score for each (5 best).
-- @ignore 5 6
WITH base AS (
  SELECT o.customer_id,
         datediff(DATE'2026-11-23', CAST(MAX(o.order_ts) AS DATE)) AS recency_days,
         COUNT(DISTINCT o.order_id) AS frequency,
         SUM(i.quantity * i.unit_price) AS monetary
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status <> 'cancelled'
  GROUP BY o.customer_id
)
SELECT customer_id, recency_days, frequency, ROUND(monetary, 2) AS monetary,
       NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
       NTILE(5) OVER (ORDER BY frequency) AS f_score,
       NTILE(5) OVER (ORDER BY monetary) AS m_score
FROM base
ORDER BY monetary DESC
LIMIT 10;

-- @question 10.5
-- @text How many buyers, taken from the biggest spender down, make up 80 percent of revenue? (excluding cancelled and refunded)
WITH cust AS (
  SELECT o.customer_id, SUM(i.quantity * i.unit_price) AS revenue
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded')
  GROUP BY o.customer_id
),
cum AS (
  SELECT customer_id, revenue,
         SUM(revenue) OVER (ORDER BY revenue DESC, customer_id
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) / SUM(revenue) OVER () AS cum_share
  FROM cust
)
SELECT COUNT(*) AS customers_for_80_pct, (SELECT COUNT(*) FROM cust) AS total_customers
FROM cum
WHERE cum_share <= 0.8;

-- @question 10.6
-- @text Top 10 product pairs that appear together in the most orders.
SELECT a.product_id AS product_a, b.product_id AS product_b, COUNT(DISTINCT a.order_id) AS orders_together
FROM order_items a
JOIN order_items b ON a.order_id = b.order_id AND a.product_id < b.product_id
GROUP BY a.product_id, b.product_id
ORDER BY orders_together DESC, product_a, product_b
LIMIT 10;

-- @question 10.7
-- @text Per month: customers ordering for the first time and returning customers.
WITH first_order AS (
  SELECT customer_id, date_trunc('month', MIN(order_ts)) AS first_month
  FROM orders GROUP BY customer_id
)
SELECT CAST(date_trunc('month', o.order_ts) AS DATE) AS month_start,
       COUNT(DISTINCT CASE WHEN date_trunc('month', o.order_ts) = f.first_month THEN o.customer_id END) AS new_customers,
       COUNT(DISTINCT CASE WHEN date_trunc('month', o.order_ts) > f.first_month THEN o.customer_id END) AS returning_customers
FROM orders o
JOIN first_order f ON f.customer_id = o.customer_id
GROUP BY 1
ORDER BY 1 DESC
LIMIT 12;

-- @question 10.8
-- @text Ignoring cancelled orders, what percent of buyers placed a second order within 30 days of the first?
WITH ranked AS (
  SELECT customer_id, order_ts, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts) AS rn
  FROM orders WHERE status <> 'cancelled'
),
pairs AS (
  SELECT customer_id,
         MAX(CASE WHEN rn = 1 THEN order_ts END) AS first_ts,
         MAX(CASE WHEN rn = 2 THEN order_ts END) AS second_ts
  FROM ranked GROUP BY customer_id
)
SELECT COUNT(*) AS buyers,
       COUNT_IF(second_ts IS NOT NULL AND second_ts <= first_ts + INTERVAL 30 DAYS) AS repeat_within_30d,
       ROUND(100.0 * COUNT_IF(second_ts IS NOT NULL AND second_ts <= first_ts + INTERVAL 30 DAYS) / COUNT(*), 2) AS repeat_pct
FROM pairs;

-- @question 10.9
-- @text Churn: buyers whose last order was more than 90 days before 2026-11-23.
WITH last_orders AS (
  SELECT customer_id, MAX(order_ts) AS last_order_ts
  FROM orders WHERE status <> 'cancelled' GROUP BY customer_id
)
SELECT COUNT(*) AS total_buyers,
       COUNT_IF(last_order_ts < date_sub(DATE'2026-11-23', 90)) AS churned_90d
FROM last_orders;

-- @question 10.10
-- @text Order value statistics: mean, approximate 50th, 90th and 99th percentiles, and exact median.
WITH t AS (SELECT order_id, SUM(quantity * unit_price) AS order_total FROM order_items GROUP BY order_id)
SELECT ROUND(AVG(order_total), 2) AS mean_value,
       percentile_approx(order_total, array(0.5, 0.9, 0.99)) AS p50_p90_p99,
       ROUND(percentile(order_total, 0.5), 2) AS exact_median
FROM t;

-- @question 10.11
-- @text Orders whose value is more than 2.5 standard deviations above their channel's average.
WITH t AS (
  SELECT o.order_id, o.channel, SUM(i.quantity * i.unit_price) AS order_total
  FROM orders o JOIN order_items i ON i.order_id = o.order_id
  GROUP BY o.order_id, o.channel
),
z AS (
  SELECT order_id, channel, order_total,
         (order_total - AVG(order_total) OVER (PARTITION BY channel))
           / STDDEV_SAMP(order_total) OVER (PARTITION BY channel) AS z_score
  FROM t
)
SELECT order_id, channel, ROUND(order_total, 2) AS order_total, ROUND(z_score, 2) AS z_score
FROM z
WHERE z_score > 2.5
ORDER BY z_score DESC
LIMIT 10;

-- @section LEVEL 11: DATA ENGINEERING PATTERNS

-- @question 11.1
-- @text (classic) Latest change per customer in customer_updates, dropping those whose latest change is DELETE (10 rows).
WITH ranked AS (
  SELECT u.*, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, update_id DESC) AS rn
  FROM customer_updates u
)
SELECT customer_id, new_city, new_segment, updated_at
FROM ranked
WHERE rn = 1 AND op <> 'DELETE'
ORDER BY customer_id
LIMIT 10;

-- @question 11.2
-- @text (classic) SCD Type 2 from the UPDATE rows: valid_from, valid_to (9999-12-31 if current) and is_current.
WITH changes AS (
  SELECT customer_id, new_city AS city, new_segment AS segment, updated_at
  FROM customer_updates WHERE op = 'UPDATE'
)
SELECT customer_id, city, segment,
       updated_at AS valid_from,
       COALESCE(LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at),
                TIMESTAMP'9999-12-31 00:00:00') AS valid_to,
       LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at) IS NULL AS is_current
FROM changes
ORDER BY customer_id, valid_from
LIMIT 15;

-- @question 11.3
-- @text Count orders by the customer's segment at the time of the order (NULL before their first UPDATE).
WITH scd AS (
  SELECT customer_id, new_segment AS segment, updated_at AS valid_from,
         COALESCE(LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at),
                  TIMESTAMP'9999-12-31 00:00:00') AS valid_to
  FROM customer_updates WHERE op = 'UPDATE'
)
SELECT s.segment AS segment_at_order_time, COUNT(*) AS orders
FROM orders o
LEFT JOIN scd s
  ON s.customer_id = o.customer_id AND o.order_ts >= s.valid_from AND o.order_ts < s.valid_to
WHERE o.customer_id <= 600
GROUP BY s.segment
ORDER BY orders DESC;

-- @question 11.4
-- @text Data quality report: one row per check with its failed-row count (see the expected rows for the check names).
SELECT 'orders_duplicate_ids' AS check_name, COUNT(*) AS failed_rows
FROM (SELECT order_id FROM orders GROUP BY order_id HAVING COUNT(*) > 1) d
UNION ALL
SELECT 'orders_orphan_customer', COUNT(*)
FROM orders o LEFT ANTI JOIN customers c ON o.customer_id = c.customer_id
UNION ALL
SELECT 'orders_shipped_before_ordered', COUNT(*)
FROM orders WHERE ship_date < CAST(order_ts AS DATE)
UNION ALL
SELECT 'orders_delivered_without_date', COUNT(*)
FROM orders WHERE status = 'delivered' AND delivery_date IS NULL
UNION ALL
SELECT 'orders_discount_out_of_range', COUNT(*)
FROM orders WHERE discount_pct < 0 OR discount_pct > 100
UNION ALL
SELECT 'customers_missing_email', COUNT(*)
FROM customers WHERE email IS NULL
UNION ALL
SELECT 'web_events_duplicate_event_id', COUNT(*)
FROM (SELECT event_id FROM web_events GROUP BY event_id HAVING COUNT(*) > 1) d2;

-- @question 11.5
-- @text Fingerprint of orders: row count, distinct order_ids, and the sum of hash(order_id, customer_id, status) as BIGINT.
-- @parts 1
SELECT COUNT(*) AS n_rows, COUNT(DISTINCT order_id) AS distinct_ids,
       SUM(CAST(hash(order_id, customer_id, status) AS BIGINT)) AS fingerprint
FROM orders;
SELECT status, COUNT(*) AS rows_missing_from_copy
FROM (SELECT * FROM orders
      EXCEPT
      SELECT * FROM orders WHERE status <> 'pending') t
GROUP BY status;

-- @question 11.6
-- @text Revenue by category and channel with subtotals and grand total (ROLLUP), flagging subtotal rows with grouping().
SELECT p.category, o.channel,
       ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue,
       grouping(p.category) AS is_all_categories,
       grouping(o.channel) AS is_all_channels
FROM order_items i
JOIN orders o ON o.order_id = i.order_id
JOIN products p ON p.product_id = i.product_id
GROUP BY ROLLUP (p.category, o.channel)
ORDER BY p.category, o.channel;

-- @question 11.7
-- @text For 5 orders: md5 of order_id and customer_id joined by '|', plus a random UUID.
-- @ignore 4
SELECT order_id, customer_id,
       md5(concat_ws('|', CAST(order_id AS STRING), CAST(customer_id AS STRING))) AS row_hash_key,
       uuid() AS random_id
FROM orders
LIMIT 5;

-- @question 11.8
-- @text Count the rows in a 1 percent sample of orders.
SELECT COUNT(*) AS sampled_rows FROM orders TABLESAMPLE (1 PERCENT);

-- @question 11.9
-- @text The 10 busiest customers, with their order count as a multiple of the average orders per customer.
-- @ties 2
SELECT customer_id, COUNT(*) AS orders,
       ROUND(COUNT(*) / (SELECT COUNT(*) / COUNT(DISTINCT customer_id) FROM orders), 1) AS times_average
FROM orders
GROUP BY customer_id
ORDER BY orders DESC
LIMIT 10;

-- @question 11.10
-- @text Revenue per category from order_items and products, with a broadcast hint on products (no EXPLAIN needed).
EXPLAIN FORMATTED
SELECT /*+ BROADCAST(p) */ p.category, SUM(i.quantity * i.unit_price) AS revenue
FROM order_items i
JOIN products p ON p.product_id = i.product_id
GROUP BY p.category;

-- @question 11.11
-- @text Build fact_orders partitioned by order_month (see :answer). Graded: count its orders in month 2026-11.
DROP TABLE IF EXISTS fact_orders;
CREATE TABLE fact_orders USING parquet PARTITIONED BY (order_month) AS
SELECT order_id, customer_id, order_ts, status, channel, date_format(order_ts, 'yyyy-MM') AS order_month
FROM orders;
EXPLAIN FORMATTED SELECT COUNT(*) FROM fact_orders WHERE order_month = '2026-11';
SELECT COUNT(*) AS nov_2026_orders FROM fact_orders WHERE order_month = '2026-11';

-- @question 11.12
-- @text Reload November 2026 of fact_orders with dynamic overwrite (see :answer). Graded: orders per month afterwards.
-- @needs 11.11
SET spark.sql.sources.partitionOverwriteMode=dynamic;
INSERT OVERWRITE TABLE fact_orders PARTITION (order_month)
SELECT order_id, customer_id, order_ts, status, channel, date_format(order_ts, 'yyyy-MM') AS order_month
FROM orders
WHERE order_ts >= '2026-11-01';
SELECT order_month, COUNT(*) AS orders FROM fact_orders GROUP BY order_month ORDER BY order_month DESC LIMIT 3;

-- @question 11.13
-- @text Approximate distinct counts are much cheaper on huge data. Compare with the exact count.
SELECT COUNT(DISTINCT user_id) AS exact_users, approx_count_distinct(user_id) AS approx_users
FROM web_events;

-- @section LEVEL 12: FIX THE BROKEN QUERY

-- @question 12.1
-- @text This should list delivered order counts for customers 2451 to 2500, including zeros. Some customers disappear. Fix it.
-- @show SELECT c.customer_id, COUNT(o.order_id) AS delivered_orders
-- @show FROM customers c LEFT JOIN orders o ON o.customer_id = c.customer_id
-- @show WHERE o.status = 'delivered' AND c.customer_id BETWEEN 2451 AND 2500
-- @show GROUP BY c.customer_id
-- @hint What does WHERE do to the NULL rows that a LEFT JOIN creates?
SELECT c.customer_id, COUNT(o.order_id) AS delivered_orders
FROM customers c LEFT JOIN orders o ON o.customer_id = c.customer_id AND o.status = 'delivered'
WHERE c.customer_id BETWEEN 2451 AND 2500 GROUP BY c.customer_id;

-- @question 12.2
-- @text Orders and revenue per channel. The order counts are far too high. Fix it.
-- @show SELECT o.channel, COUNT(*) AS orders, ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
-- @show FROM orders o JOIN order_items i ON i.order_id = o.order_id GROUP BY o.channel
-- @hint After the join, what does one row stand for?
SELECT o.channel, COUNT(DISTINCT o.order_id) AS orders, ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue
FROM orders o JOIN order_items i ON i.order_id = o.order_id GROUP BY o.channel;

-- @question 12.3
-- @text For customers 1 to 20, show the time and status of the latest order. The status can come from a different order. Fix it.
-- @show SELECT customer_id, MAX(order_ts) AS last_order_ts, MAX(status) AS last_status
-- @show FROM orders WHERE customer_id <= 20 GROUP BY customer_id
-- @hint MAX of each column is worked out separately. Look up max_by.
SELECT customer_id, MAX(order_ts) AS last_order_ts, max_by(status, order_ts) AS last_status
FROM orders WHERE customer_id <= 20 GROUP BY customer_id;

-- @question 12.4
-- @text Count web orders that are delivered or shipped. This counts too many. Fix it.
-- @show SELECT COUNT(*) AS web_orders FROM orders
-- @show WHERE status = 'delivered' OR status = 'shipped' AND channel = 'web'
-- @hint AND binds more tightly than OR.
SELECT COUNT(*) AS web_orders FROM orders WHERE status IN ('delivered', 'shipped') AND channel = 'web';

-- @question 12.5
-- @text Count the orders of September 2026. This misses some. Fix it.
-- @show SELECT COUNT(*) AS september_orders FROM orders
-- @show WHERE order_ts BETWEEN '2026-09-01' AND '2026-09-30'
-- @hint What time of day does '2026-09-30' mean for a timestamp?
SELECT COUNT(*) AS september_orders FROM orders WHERE order_ts >= '2026-09-01' AND order_ts < '2026-10-01';

-- @section LEVEL 13: BUSINESS PROBLEMS (revenue = quantity * unit_price, excluding cancelled and refunded orders)

-- @question 13.1
-- @text What percent of revenue comes from the top 10 percent of buyers (NTILE(10) by revenue, ties by customer_id)?
WITH c AS (SELECT o.customer_id, SUM(i.quantity * i.unit_price) AS revenue FROM orders o
  JOIN order_items i ON i.order_id = o.order_id WHERE o.status NOT IN ('cancelled', 'refunded') GROUP BY o.customer_id),
t AS (SELECT revenue, NTILE(10) OVER (ORDER BY revenue DESC, customer_id) AS tile FROM c)
SELECT ROUND(100.0 * SUM(CASE WHEN tile = 1 THEN revenue ELSE 0 END) / SUM(revenue), 2) AS top10_pct FROM t;

-- @question 13.2
-- @text Which categories earn best? Per category: revenue and gross margin percent of revenue (cost = quantity * cost_price).
SELECT p.category, ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue,
  ROUND(100.0 * SUM(i.quantity * (i.unit_price - p.cost_price)) / SUM(i.quantity * i.unit_price), 1) AS margin_pct
FROM orders o JOIN order_items i ON i.order_id = o.order_id JOIN products p ON p.product_id = i.product_id
WHERE o.status NOT IN ('cancelled', 'refunded') GROUP BY p.category;

-- @question 13.3
-- @text Per customer segment: number of orders and average order value.
WITH t AS (SELECT o.order_id, o.customer_id, SUM(i.quantity * i.unit_price) AS total FROM orders o
  JOIN order_items i ON i.order_id = o.order_id WHERE o.status NOT IN ('cancelled', 'refunded') GROUP BY o.order_id, o.customer_id)
SELECT c.segment, COUNT(*) AS orders, ROUND(AVG(t.total), 2) AS avg_order_value
FROM t JOIN customers c ON c.customer_id = t.customer_id GROUP BY c.segment;

-- @question 13.4
-- @text How long do buyers wait between orders? The median number of days between one order and the next (not cancelled or refunded).
WITH g AS (SELECT datediff(order_ts, LAG(order_ts) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id)) AS gap
  FROM orders WHERE status NOT IN ('cancelled', 'refunded'))
SELECT percentile(gap, 0.5) AS median_gap_days FROM g;

-- @question 13.5
-- @text Who is the biggest spender in each city? One row per city, ties go to the lower customer_id.
WITH s AS (SELECT c.city, c.customer_id, SUM(i.quantity * i.unit_price) AS revenue FROM customers c
  JOIN orders o ON o.customer_id = c.customer_id JOIN order_items i ON i.order_id = o.order_id
  WHERE o.status NOT IN ('cancelled', 'refunded') GROUP BY c.city, c.customer_id),
r AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY city ORDER BY revenue DESC, customer_id) AS rn FROM s)
SELECT city, customer_id, ROUND(revenue, 2) AS revenue FROM r WHERE rn = 1;

-- @section LEVEL 14: RETENTION AND COHORTS (ignore cancelled orders)

-- @question 14.1
-- @text For each month from January to October 2026: buyers, how many of them also ordered the next month, and that percent.
WITH m AS (SELECT DISTINCT customer_id, CAST(date_trunc('month', order_ts) AS DATE) AS month_start
  FROM orders WHERE status <> 'cancelled')
SELECT a.month_start, COUNT(*) AS buyers, COUNT(b.customer_id) AS retained,
  ROUND(100.0 * COUNT(b.customer_id) / COUNT(*), 2) AS retained_pct
FROM m a LEFT JOIN m b ON b.customer_id = a.customer_id AND b.month_start = add_months(a.month_start, 1)
WHERE a.month_start >= '2026-01-01' AND a.month_start <= '2026-10-01' GROUP BY a.month_start;

-- @question 14.2
-- @text How many customers came back after being away: at least one gap of more than 180 days between two orders?
WITH g AS (SELECT customer_id, datediff(order_ts, LAG(order_ts) OVER (PARTITION BY customer_id ORDER BY order_ts)) AS gap
  FROM orders WHERE status <> 'cancelled')
SELECT COUNT(DISTINCT customer_id) AS reactivated_customers FROM g WHERE gap > 180;

-- @question 14.3
-- @text Per month of 2026: revenue from new customers (their first order month) and from returning customers.
WITH f AS (SELECT customer_id, date_trunc('month', MIN(order_ts)) AS first_month FROM orders WHERE status <> 'cancelled' GROUP BY customer_id)
SELECT CAST(date_trunc('month', o.order_ts) AS DATE) AS month_start,
  ROUND(SUM(CASE WHEN date_trunc('month', o.order_ts) = f.first_month THEN i.quantity * i.unit_price ELSE 0 END), 2) AS new_revenue,
  ROUND(SUM(CASE WHEN date_trunc('month', o.order_ts) > f.first_month THEN i.quantity * i.unit_price ELSE 0 END), 2) AS returning_revenue
FROM orders o JOIN order_items i ON i.order_id = o.order_id JOIN f ON f.customer_id = o.customer_id
WHERE o.status <> 'cancelled' AND o.order_ts >= '2026-01-01' GROUP BY 1;

-- @question 14.4
-- @text Customers whose first order was in Jan to Mar 2025: how many, how many ordered again within 90 days, and the percent.
WITH r AS (SELECT customer_id, order_ts, MIN(order_ts) OVER (PARTITION BY customer_id) AS first_ts,
  ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS rn FROM orders WHERE status <> 'cancelled'),
c AS (SELECT customer_id, MAX(CASE WHEN rn = 2 AND datediff(order_ts, first_ts) <= 90 THEN 1 ELSE 0 END) AS back
  FROM r WHERE first_ts >= '2025-01-01' AND first_ts < '2025-04-01' GROUP BY customer_id)
SELECT COUNT(*) AS cohort_size, SUM(back) AS returned_90d, ROUND(100.0 * SUM(back) / COUNT(*), 2) AS pct FROM c;

-- @question 14.5
-- @text How many customers ordered in September 2026 but not in October 2026?
SELECT COUNT(*) AS lost_customers FROM (
  SELECT customer_id FROM orders WHERE status <> 'cancelled' AND order_ts >= '2026-09-01' AND order_ts < '2026-10-01'
  EXCEPT
  SELECT customer_id FROM orders WHERE status <> 'cancelled' AND order_ts >= '2026-10-01' AND order_ts < '2026-11-01') t;

-- @section LEVEL 15: DATA CLEANING PROJECT (raw_signups, one step at a time)
-- @note clean_name = trimmed, repeated spaces collapsed, Proper Case. Date formats: yyyy-MM-dd, dd/MM/yyyy, MMM d, yyyy.

-- @question 15.1
-- @text Profile the dates: count rows per format, labelled 'iso' (2026-01-31), 'dmy' (31/01/2026) and 'text' (Jan 31, 2026).
SELECT CASE WHEN signup_date_str RLIKE '^[0-9]{4}-' THEN 'iso' WHEN signup_date_str RLIKE '^[0-9]{2}/' THEN 'dmy' ELSE 'text' END AS date_format_name,
  COUNT(*) AS row_count FROM raw_signups GROUP BY 1;

-- @question 15.2
-- @text How much does cleaning help? Count distinct full_name values before and after cleaning (clean_name).
SELECT COUNT(DISTINCT full_name) AS raw_names,
  COUNT(DISTINCT initcap(regexp_replace(trim(lower(full_name)), '[ ]+', ' '))) AS clean_names FROM raw_signups;

-- @question 15.3
-- @text Find repeated people: the 10 clean names with the most signups (ties in name order).
SELECT initcap(regexp_replace(trim(lower(full_name)), '[ ]+', ' ')) AS clean_name, COUNT(*) AS signups
FROM raw_signups GROUP BY 1 ORDER BY signups DESC, clean_name LIMIT 10;

-- @question 15.4
-- @text Deduplicate: keep the latest signup of each clean name (ties: highest raw_id). Show 10, in name order.
-- @hint Parse the date first, then ROW_NUMBER per clean name.
WITH c AS (SELECT raw_id, initcap(regexp_replace(trim(lower(full_name)), '[ ]+', ' ')) AS clean_name,
  CASE WHEN signup_date_str RLIKE '^[0-9]{4}-' THEN to_date(signup_date_str, 'yyyy-MM-dd')
       WHEN signup_date_str RLIKE '^[0-9]{2}/' THEN to_date(signup_date_str, 'dd/MM/yyyy')
       ELSE to_date(signup_date_str, 'MMM d, yyyy') END AS signup_date FROM raw_signups),
r AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY clean_name ORDER BY signup_date DESC, raw_id DESC) AS rn FROM c)
SELECT clean_name, raw_id, signup_date FROM r WHERE rn = 1 ORDER BY clean_name LIMIT 10;

-- @question 15.5
-- @text From the deduplicated rows (latest per clean name, ties: highest raw_id): people and total amount per signup year.
WITH c AS (SELECT raw_id, initcap(regexp_replace(trim(lower(full_name)), '[ ]+', ' ')) AS clean_name,
  CAST(regexp_replace(amount_str, ',', '') AS DECIMAL(12, 2)) AS amount,
  CASE WHEN signup_date_str RLIKE '^[0-9]{4}-' THEN to_date(signup_date_str, 'yyyy-MM-dd')
       WHEN signup_date_str RLIKE '^[0-9]{2}/' THEN to_date(signup_date_str, 'dd/MM/yyyy')
       ELSE to_date(signup_date_str, 'MMM d, yyyy') END AS signup_date FROM raw_signups),
r AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY clean_name ORDER BY signup_date DESC, raw_id DESC) AS rn FROM c)
SELECT year(signup_date) AS yr, COUNT(*) AS people, SUM(amount) AS total_amount FROM r WHERE rn = 1 GROUP BY 1;

-- @section LEVEL 16: PERFORMANCE (the result AND the query plan are checked)

-- @question 16.1
-- @text For customers 1 to 100, the order_id of the latest order (ties: highest order_id). Do it with NO join.
-- @show SELECT o.customer_id, o.order_id FROM orders o JOIN (SELECT customer_id, MAX(order_ts) AS ts
-- @show FROM orders GROUP BY customer_id) m ON o.customer_id = m.customer_id AND o.order_ts = m.ts
-- @show WHERE o.customer_id <= 100
-- @plan_without Join
-- @hint max_by with a struct, or ROW_NUMBER.
SELECT customer_id, max_by(order_id, struct(order_ts, order_id)) AS order_id FROM orders WHERE customer_id <= 100 GROUP BY customer_id;

-- @question 16.2
-- @text Per channel: all orders and delivered orders. Read the table once, with at most 1 shuffle.
-- @show SELECT a.channel, a.orders, d.delivered FROM
-- @show (SELECT channel, COUNT(*) AS orders FROM orders GROUP BY channel) a JOIN
-- @show (SELECT channel, COUNT(*) AS delivered FROM orders WHERE status = 'delivered' GROUP BY channel) d
-- @show ON a.channel = d.channel
-- @max_shuffles 1
SELECT channel, COUNT(*) AS orders, COUNT_IF(status = 'delivered') AS delivered FROM orders GROUP BY channel;

-- @question 16.3
-- @text List order_id and status of all cancelled and all returned orders, with no shuffle at all.
-- @show SELECT order_id, status FROM orders WHERE status = 'cancelled'
-- @show UNION
-- @show SELECT order_id, status FROM orders WHERE status = 'returned'
-- @max_shuffles 0
-- @hint The two sets cannot overlap, so do you need to remove duplicates?
SELECT order_id, status FROM orders WHERE status IN ('cancelled', 'returned');

-- @question 16.4
-- @text Count the orders of 2026 so that Spark can push the date filter down to the Parquet files.
-- @show SELECT COUNT(*) AS orders_2026 FROM orders WHERE year(order_ts) = 2026
-- @plan_needs GreaterThanOrEqual(order_ts
-- @hint Compare the column itself with dates instead of wrapping it in a function.
SELECT COUNT(*) AS orders_2026 FROM orders WHERE order_ts >= '2026-01-01' AND order_ts < '2027-01-01';

-- @question 16.5
-- @text Employees earning more than their department's average (emp_name, dept, salary). Do it with NO join.
-- @show SELECT emp_name, dept, salary FROM employees e
-- @show WHERE salary > (SELECT AVG(salary) FROM employees x WHERE x.dept = e.dept)
-- @plan_without Join
-- @hint A window function can put the average on every row.
SELECT emp_name, dept, salary FROM (SELECT *, AVG(salary) OVER (PARTITION BY dept) AS a FROM employees) t WHERE salary > a;

-- @section LEVEL 17: PREDICT THE OUTPUT (type the result yourself, do not run it)

-- @question 17.1
-- @mode predict
-- @text What does this return?
-- @show SELECT COUNT(*), COUNT(x), SUM(x), AVG(x) FROM VALUES (10), (NULL), (20) AS t(x)
-- @hint Which aggregates skip NULL?
SELECT COUNT(*) AS all_rows, COUNT(x) AS non_null, SUM(x) AS total, AVG(x) AS average FROM VALUES (10), (NULL), (20) AS t(x);

-- @question 17.2
-- @mode predict
-- @text What does this return?
-- @show SELECT COUNT(*) FROM VALUES (1), (2), (3) AS t(x) WHERE x NOT IN (1, NULL)
-- @hint Is 2 <> NULL true, false or unknown?
SELECT COUNT(*) AS n FROM VALUES (1), (2), (3) AS t(x) WHERE x NOT IN (1, NULL);

-- @question 17.3
-- @mode predict
-- @text What does this return? One line per row.
-- @show SELECT d, SUM(v) OVER (ORDER BY d) FROM VALUES (1, 10), (2, 20), (2, 30), (3, 40) AS t(d, v)
-- @hint The default frame treats rows with the same d as peers.
SELECT d, SUM(v) OVER (ORDER BY d) AS running FROM VALUES (1, 10), (2, 20), (2, 30), (3, 40) AS t(d, v);

-- @question 17.4
-- @mode predict
-- @text What does this return? One line per row.
-- @show SELECT a.id, b.v FROM VALUES (1), (2), (3) AS a(id)
-- @show LEFT JOIN VALUES (1, 'x'), (2, 'y') AS b(id, v) ON a.id = b.id AND b.v = 'x'
-- @hint A condition in ON never removes rows from the left table.
SELECT a.id, b.v FROM VALUES (1), (2), (3) AS a(id) LEFT JOIN VALUES (1, 'x'), (2, 'y') AS b(id, v) ON a.id = b.id AND b.v = 'x';

-- @question 17.5
-- @mode predict
-- @text What does this return? (one row, four values)
-- @show SELECT 5 / 2, 5 DIV 2, NULL = NULL, NULL <=> NULL
-- @hint <=> is null-safe equality.
SELECT 5 / 2 AS a, 5 DIV 2 AS b, NULL = NULL AS c, NULL <=> NULL AS d;

-- @section LEVEL 18: YOUR NOTEBOOK QUESTIONS (18.n is your question n; answer in SQL or PySpark)

-- @question 18.1
-- @text Tweet histogram for 2022: for each number of tweets per user (tweet_bucket), how many users posted that many?
-- @setup CREATE OR REPLACE TEMP VIEW tweets AS SELECT * FROM VALUES (214252, 111, 'Am considering taking Tesla private at $420. Funding secured.', TIMESTAMP'2021-12-30 00:00:00'), (214263, 113, 'Am considering taking Tesla private at $420. Funding secured.', TIMESTAMP'2021-12-30 00:00:00'), (214257, 119, 'Am considering taking Tesla private at $420. Funding secured.', TIMESTAMP'2021-12-30 00:00:00'), (214255, 116, 'Am considering taking Tesla private at $420. Funding secured.', TIMESTAMP'2021-12-30 00:00:00'), (739252, 111, 'Despite the constant negative press covfefe', TIMESTAMP'2022-01-01 00:00:00'), (846402, 111, 'Following @NickSinghTech on Twitter changed my life!', TIMESTAMP'2022-02-14 00:00:00'), (241425, 254, 'If the salary is so competitive why won’t you tell me what it is?', TIMESTAMP'2022-03-01 00:00:00'), (231574, 148, 'I no longer have a manager. I can\'t be managed', TIMESTAMP'2022-03-23 00:00:00') AS t(tweet_id, user_id, msg, tweet_date)
SELECT c AS tweet_bucket, COUNT(*) AS users_num FROM (SELECT user_id, COUNT(*) AS c FROM tweets WHERE year(tweet_date) = 2022 GROUP BY user_id) t GROUP BY c;

-- @question 18.2
-- @text Candidates who have all of Python, Tableau and PostgreSQL, by candidate_id ascending.
-- @setup CREATE OR REPLACE TEMP VIEW candidates AS SELECT * FROM VALUES (123, 'Python'), (123, 'Tableau'), (123, 'PostgreSQL'), (234, 'R'), (234, 'PowerBI'), (234, 'SQL Server'), (345, 'Python'), (345, 'Tableau') AS t(candidate_id, skill)
-- @order 1
SELECT candidate_id FROM candidates WHERE skill IN ('Python', 'Tableau', 'PostgreSQL') GROUP BY candidate_id HAVING COUNT(DISTINCT skill) = 3 ORDER BY candidate_id;

-- @question 18.3
-- @text IDs of pages with zero likes, ascending.
-- @setup CREATE OR REPLACE TEMP VIEW pages AS SELECT * FROM VALUES (20001, 'SQL Solutions'), (20045, 'Brain Exercises'), (20701, 'Tips for Data Analysts') AS t(page_id, page_name)
-- @setup CREATE OR REPLACE TEMP VIEW page_likes AS SELECT * FROM VALUES (111, 20001, TIMESTAMP'2022-04-08 00:00:00'), (121, 20045, TIMESTAMP'2022-03-12 00:00:00'), (156, 20001, TIMESTAMP'2022-07-25 00:00:00') AS t(user_id, page_id, liked_date)
-- @order 1
SELECT page_id FROM pages p LEFT ANTI JOIN page_likes l ON p.page_id = l.page_id ORDER BY page_id;

-- @question 18.4
-- @text Parts started but not finished (no finish_date), with the assembly step.
-- @setup CREATE OR REPLACE TEMP VIEW parts_assembly AS SELECT * FROM VALUES ('battery', TIMESTAMP'2022-01-22 00:00:00', 1), ('battery', TIMESTAMP'2022-02-22 00:00:00', 2), ('battery', TIMESTAMP'2022-03-22 00:00:00', 3), ('bumper', TIMESTAMP'2022-01-22 00:00:00', 1), ('bumper', TIMESTAMP'2022-02-22 00:00:00', 2), ('bumper', NULL, 3), ('bumper', NULL, 4) AS t(part, finish_date, assembly_step)
SELECT part, assembly_step FROM parts_assembly WHERE finish_date IS NULL;

-- @question 18.5
-- @text Total views on laptop, and on mobile (tablet plus phone).
-- @setup CREATE OR REPLACE TEMP VIEW viewership AS SELECT * FROM VALUES (123, 'tablet', TIMESTAMP'2022-01-02 00:00:00'), (125, 'laptop', TIMESTAMP'2022-01-07 00:00:00'), (128, 'laptop', TIMESTAMP'2022-02-09 00:00:00'), (129, 'phone', TIMESTAMP'2022-02-09 00:00:00'), (145, 'tablet', TIMESTAMP'2022-02-24 00:00:00') AS t(user_id, device_type, view_time)
SELECT COUNT_IF(device_type = 'laptop') AS laptop_views, COUNT_IF(device_type IN ('tablet', 'phone')) AS mobile_views FROM viewership;

-- @question 18.6
-- @text For users with at least 2 posts in 2021: days between their first and last post of 2021.
-- @setup CREATE OR REPLACE TEMP VIEW posts AS SELECT * FROM VALUES ('151652', 599415, 'Need a hug', TIMESTAMP'2021-07-10 12:00:00'), ('661093', 624356, 'Bed. Class 8-12. Work 12-3. Gym 3-5 or 6. Then class 6-10. Another day that\'s gonna fly by. I miss my girlfriend', TIMESTAMP'2021-07-29 13:00:00'), ('004239', 784254, 'Happy 4th of July!', TIMESTAMP'2021-07-04 11:00:00'), ('661093', 442560, 'Just going to cry myself to sleep after watching Marley and Me.', TIMESTAMP'2021-07-08 14:00:00'), ('151652', 111766, 'I\'m so done with covid - need travelling ASAP!', TIMESTAMP'2021-07-12 19:00:00') AS t(user_id, post_id, post_content, post_date)
SELECT user_id, datediff(MAX(post_date), MIN(post_date)) AS days_between FROM posts WHERE year(post_date) = 2021 GROUP BY user_id HAVING COUNT(*) >= 2;

-- @question 18.7
-- @text The top 2 senders in August 2022 with their message counts, highest first.
-- @setup CREATE OR REPLACE TEMP VIEW messages AS SELECT * FROM VALUES (901, 3601, 4500, 'You up?', TIMESTAMP'2022-08-03 00:00:00'), (902, 4500, 3601, 'Only if you\'re buying', TIMESTAMP'2022-08-03 00:00:00'), (743, 3601, 8752, 'Let\'s take this offline', TIMESTAMP'2022-06-14 00:00:00'), (922, 3601, 4500, 'Get on the call', TIMESTAMP'2022-08-10 00:00:00') AS t(message_id, sender_id, receiver_id, content, sent_date)
-- @order 2
SELECT sender_id, COUNT(*) AS message_count FROM messages WHERE year(sent_date) = 2022 AND month(sent_date) = 8 GROUP BY sender_id ORDER BY message_count DESC LIMIT 2;

-- @question 18.8
-- @text How many companies posted duplicate listings (same title and description)?
-- @setup CREATE OR REPLACE TEMP VIEW job_listings AS SELECT * FROM VALUES (248, 827, 'Business Analyst', 'Business analyst evaluates past and current business data with the primary goal of improving decision-making processes within organizations.'), (149, 845, 'Business Analyst', 'Business analyst evaluates past and current business data with the primary goal of improving decision-making processes within organizations.'), (945, 345, 'Data Analyst', 'Data analyst reviews data to identify key insights into a business\'s customers and ways the data can be used to solve problems.'), (164, 345, 'Data Analyst', 'Data analyst reviews data to identify key insights into a business\'s customers and ways the data can be used to solve problems.'), (172, 244, 'Data Engineer', 'Data engineer works in a variety of settings to build systems that collect, manage, and convert raw data into usable information for data scientists and business analysts to interpret.') AS t(job_id, company_id, title, description)
SELECT COUNT(DISTINCT company_id) AS duplicate_companies FROM (SELECT company_id FROM job_listings GROUP BY company_id, title, description HAVING COUNT(*) > 1) t;

-- @question 18.9
-- @text Top 3 cities by number of Completed trades, highest first.
-- @setup CREATE OR REPLACE TEMP VIEW trades AS SELECT * FROM VALUES (100101, 111, 10, 'Cancelled', TIMESTAMP'2022-08-17 12:00:00', 9.8D), (100102, 111, 10, 'Completed', TIMESTAMP'2022-08-17 12:00:00', 10.0D), (100259, 148, 35, 'Completed', TIMESTAMP'2022-08-25 12:00:00', 5.1D), (100264, 148, 40, 'Completed', TIMESTAMP'2022-08-26 12:00:00', 4.8D), (100305, 300, 15, 'Completed', TIMESTAMP'2022-09-05 12:00:00', 10.0D), (100400, 178, 32, 'Completed', TIMESTAMP'2022-09-17 12:00:00', 12.0D), (100565, 265, 2, 'Completed', TIMESTAMP'2022-09-27 12:00:00', 8.7D) AS t(order_id, user_id, quantity, status, trade_date, price)
-- @setup CREATE OR REPLACE TEMP VIEW users AS SELECT * FROM VALUES (111, 'San Francisco', 'rrok10@gmail.com', TIMESTAMP'2021-08-03 12:00:00'), (148, 'Boston', 'sailor9820@gmail.com', TIMESTAMP'2021-08-20 12:00:00'), (178, 'San Francisco', 'harrypotterfan182@gmail.com', TIMESTAMP'2022-01-05 12:00:00'), (265, 'Denver', 'shadower_@hotmail.com', TIMESTAMP'2022-02-26 12:00:00'), (300, 'San Francisco', 'houstoncowboy1122@hotmail.com', TIMESTAMP'2022-06-30 12:00:00') AS t(user_id, city, email, signup_date)
-- @order 2
SELECT u.city, COUNT(*) AS total_orders FROM trades t JOIN users u ON t.user_id = u.user_id WHERE t.status = 'Completed' GROUP BY u.city ORDER BY total_orders DESC LIMIT 3;

-- @question 18.10
-- @text Average stars per month (number) and product, 2 decimals, sorted by month then product.
-- @setup CREATE OR REPLACE TEMP VIEW reviews AS SELECT * FROM VALUES (6171, 123, TIMESTAMP'2022-06-08 00:00:00', 50001, 4), (7802, 265, TIMESTAMP'2022-06-10 00:00:00', 69852, 4), (5293, 362, TIMESTAMP'2022-06-18 00:00:00', 50001, 3), (6352, 192, TIMESTAMP'2022-07-26 00:00:00', 69852, 3), (4517, 981, TIMESTAMP'2022-07-05 00:00:00', 69852, 2) AS t(review_id, user_id, submit_date, product_id, stars)
-- @order 1 2
SELECT month(submit_date) AS mth, product_id, ROUND(AVG(stars), 2) AS avg_stars FROM reviews GROUP BY 1, 2 ORDER BY 1, 2;

-- @question 18.11
-- @text Click-through rate per app in 2022: 100.0 * clicks / impressions, 2 decimals.
-- @setup CREATE OR REPLACE TEMP VIEW app_events AS SELECT * FROM VALUES (123, 'impression', TIMESTAMP'2022-07-18 11:36:12'), (123, 'impression', TIMESTAMP'2022-07-18 11:37:12'), (123, 'click', TIMESTAMP'2022-07-18 11:37:42'), (234, 'impression', TIMESTAMP'2022-07-18 14:15:12'), (234, 'click', TIMESTAMP'2022-07-18 14:16:12') AS t(app_id, event_type, event_time)
SELECT app_id, ROUND(100.0 * COUNT_IF(event_type = 'click') / COUNT_IF(event_type = 'impression'), 2) AS ctr FROM app_events WHERE year(event_time) = 2022 GROUP BY app_id;

-- @question 18.12
-- @text User IDs that did not confirm on signup day but confirmed on the next day.
-- @setup CREATE OR REPLACE TEMP VIEW signups AS SELECT * FROM VALUES (125, 7771, TIMESTAMP'2022-06-14 00:00:00'), (433, 1052, TIMESTAMP'2022-07-09 00:00:00') AS t(email_id, user_id, signup_date)
-- @setup CREATE OR REPLACE TEMP VIEW texts AS SELECT * FROM VALUES (6878, 125, 'Confirmed', TIMESTAMP'2022-06-14 00:00:00'), (6997, 433, 'Not Confirmed', TIMESTAMP'2022-07-09 00:00:00'), (7000, 433, 'Confirmed', TIMESTAMP'2022-07-10 00:00:00') AS t(text_id, email_id, signup_action, action_date)
SELECT DISTINCT s.user_id FROM signups s JOIN texts t ON s.email_id = t.email_id WHERE t.signup_action = 'Confirmed' AND datediff(t.action_date, s.signup_date) = 1;

-- @question 18.13
-- @text Histogram for Q3 2023: number of unique queries run, and how many employees ran that many (include 0).
-- @setup CREATE OR REPLACE TEMP VIEW query_log AS SELECT * FROM VALUES (3, 856987, TIMESTAMP'2023-07-01 03:25:12', 2698), (3, 286115, TIMESTAMP'2023-07-01 04:34:38', 2705), (3, 33683, TIMESTAMP'2023-07-02 10:55:14', 91), (1, 413477, TIMESTAMP'2023-07-15 11:35:09', 470), (1, 421983, TIMESTAMP'2023-07-01 14:33:47', 3020), (2, 17745, TIMESTAMP'2023-07-01 14:33:47', 2093), (2, 958745, TIMESTAMP'2023-07-02 08:11:45', 512), (2, 684293, TIMESTAMP'2023-07-22 18:42:31', 1630), (2, 385739, TIMESTAMP'2023-07-25 14:25:17', 240), (2, 123456, TIMESTAMP'2023-07-26 16:12:18', 950) AS t(employee_id, query_id, query_starttime, execution_time)
-- @setup CREATE OR REPLACE TEMP VIEW staff AS SELECT * FROM VALUES (1, 'Judas Beardon', 'Male'), (2, 'Lainey Franciotti', 'Female'), (3, 'Ashbey Strahan', 'Male'), (4, 'nikhil', 'Male') AS t(employee_id, full_name, gender)
-- @order 1
WITH c AS (SELECT s.employee_id, COUNT(DISTINCT q.query_id) AS unique_queries FROM staff s LEFT JOIN query_log q
   ON q.employee_id = s.employee_id AND q.query_starttime >= '2023-07-01' AND q.query_starttime < '2023-10-01' GROUP BY s.employee_id)
 SELECT unique_queries, COUNT(*) AS employee_count FROM c GROUP BY unique_queries ORDER BY unique_queries;

-- @question 18.14
-- @text Per card: highest minus lowest monthly issued amount, biggest difference first.
-- @setup CREATE OR REPLACE TEMP VIEW cards_issued AS SELECT * FROM VALUES ('Chase Freedom Flex', 55000, 1, 2021), ('Chase Freedom Flex', 60000, 2, 2021), ('Chase Freedom Flex', 65000, 3, 2021), ('Chase Freedom Flex', 70000, 4, 2021), ('Chase Sapphire Reserve', 170000, 1, 2021), ('Chase Sapphire Reserve', 175000, 2, 2021), ('Chase Sapphire Reserve', 180000, 3, 2021) AS t(card_name, issued_amount, issue_month, issue_year)
-- @order 2
SELECT card_name, MAX(issued_amount) - MIN(issued_amount) AS difference FROM cards_issued GROUP BY card_name ORDER BY difference DESC;

-- @question 18.15
-- @text Mean number of items per order, rounded to 1 decimal.
-- @setup CREATE OR REPLACE TEMP VIEW items_per_order AS SELECT * FROM VALUES (1, 500), (2, 1000), (3, 800), (4, 1000) AS t(item_count, order_occurrences)
SELECT ROUND(SUM(item_count * order_occurrences) / SUM(order_occurrences), 1) AS mean FROM items_per_order;

-- @question 18.16
-- @text Top 3 drugs by profit (total_sales - cogs), with the profit, highest first.
-- @setup CREATE OR REPLACE TEMP VIEW pharmacy_sales AS SELECT * FROM VALUES (9, 37410, 293452.54D, 208876.01D, 'Eli Lilly', 'Zyprexa'), (34, 94698, 600997.19D, 521182.16D, 'AstraZeneca', 'Surmontil'), (61, 77023, 500101.61D, 419174.97D, 'Biogen', 'Varicose Relief'), (136, 144814, 1084258.0D, 1006447.73D, 'Biogen', 'Burkhart') AS t(product_id, units_sold, total_sales, cogs, manufacturer, drug)
-- @order 2
SELECT drug, ROUND(total_sales - cogs, 2) AS total_profit FROM pharmacy_sales ORDER BY total_profit DESC LIMIT 3;

-- @question 18.17
-- @text Manufacturers with loss-making drugs: number of such drugs and total loss (positive), biggest loss first.
-- @setup CREATE OR REPLACE TEMP VIEW pharmacy_losses AS SELECT * FROM VALUES (156, 89514, 3130097.0D, 3427421.73D, 'Biogen', 'Acyclovir'), (25, 222331, 2753546.0D, 2974975.36D, 'AbbVie', 'Lamivudine and Zidovudine'), (50, 90484, 2521023.73D, 2742445.9D, 'Eli Lilly', 'Dermasorb TA Complete Kit'), (98, 110746, 813188.82D, 140422.87D, 'Biogen', 'Medi-Chord') AS t(product_id, units_sold, total_sales, cogs, manufacturer, drug)
-- @order 3
SELECT manufacturer, COUNT(*) AS drug_count, ROUND(SUM(cogs - total_sales), 2) AS total_loss FROM pharmacy_losses WHERE cogs > total_sales GROUP BY manufacturer ORDER BY total_loss DESC;

-- @question 18.18
-- @text Total sales per manufacturer, rounded to the nearest million, shown like '$36 million'; highest first, ties by name.
-- @setup CREATE OR REPLACE TEMP VIEW maker_sales AS SELECT * FROM VALUES (94, 132362, 2041758.41D, 1373721.7D, 'Biogen', 'UP and UP'), (9, 37410, 293452.54D, 208876.01D, 'Eli Lilly', 'Zyprexa'), (50, 90484, 2521023.73D, 2742445.9D, 'Eli Lilly', 'Dermasorb'), (61, 77023, 500101.61D, 419174.97D, 'Biogen', 'Varicose Relief'), (136, 144814, 1084258.0D, 1006447.73D, 'Biogen', 'Burkhart') AS t(product_id, units_sold, total_sales, cogs, manufacturer, drug)
-- @order 1
SELECT manufacturer, concat('$', CAST(ROUND(SUM(total_sales) / 1000000) AS INT), ' million') AS sale FROM maker_sales GROUP BY manufacturer ORDER BY ROUND(SUM(total_sales) / 1000000) DESC, manufacturer;

-- @question 18.19
-- @text How many policy holders made 3 or more calls?
-- @setup CREATE OR REPLACE TEMP VIEW calls AS SELECT * FROM VALUES (1, 'f1d012f9-9d02-4966-a968-bf6c5bc9a9fe', 'emergency assistance', TIMESTAMP'2023-04-13 19:16:53', 144), (1, '41ce8fb6-1ddd-4f50-ac31-07bfcce6aaab', 'authorisation', TIMESTAMP'2023-05-25 09:09:30', 815), (2, '9b1af84b-eedb-4c21-9730-6f099cc2cc5e', 'claims assistance', TIMESTAMP'2023-01-26 01:21:27', 992), (2, '8471a3d4-6fc7-4bb2-9fc7-4583e3638a9e', 'emergency assistance', TIMESTAMP'2023-03-09 10:58:54', 128), (2, '38208fae-bad0-49bf-99aa-7842ba2e37bc', 'benefits', TIMESTAMP'2023-06-05 07:35:43', 619) AS t(policy_holder_id, case_id, call_category, call_date, call_duration_secs)
SELECT COUNT(*) AS policy_holder_count FROM (SELECT policy_holder_id FROM calls GROUP BY policy_holder_id HAVING COUNT(case_id) >= 3) t;

-- @question 18.20
-- @text For each employee with deals: did the total reach the quota ('yes' or 'no')? Order by employee_id.
-- @setup CREATE OR REPLACE TEMP VIEW quotas AS SELECT * FROM VALUES (101, 500000), (201, 400000), (301, 600000), (401, 300000) AS t(employee_id, quota)
-- @setup CREATE OR REPLACE TEMP VIEW deals AS SELECT * FROM VALUES (101, 400000), (101, 300000), (201, 500000), (301, 500000), (401, 100000), (401, 200000) AS t(employee_id, deal_size)
-- @order 1
SELECT d.employee_id, CASE WHEN SUM(d.deal_size) >= q.quota THEN 'yes' ELSE 'no' END AS made_quota FROM deals d JOIN quotas q ON d.employee_id = q.employee_id GROUP BY d.employee_id, q.quota ORDER BY d.employee_id;

-- @question 18.21
-- @text ID and name of employees who earn more than their direct manager.
-- @setup CREATE OR REPLACE TEMP VIEW team AS SELECT * FROM VALUES (1, 'Emma Thompson', 3800, 1, 6), (2, 'Daniel Rodriguez', 2230, 1, 7), (3, 'Olivia Smith', 7000, 1, 8), (4, 'Noah Johnson', 6800, 2, 9), (5, 'Sophia Martinez', 1750, 1, 11), (6, 'Liam Brown', 13000, 3, NULL), (7, 'Ava Garcia', 12500, 3, NULL), (8, 'William Davis', 6800, 2, NULL) AS t(employee_id, name, salary, department_id, manager_id)
SELECT e.employee_id, e.name FROM team e JOIN team m ON e.manager_id = m.employee_id WHERE e.salary > m.salary;

-- @question 18.22
-- @text Each user's third transaction: user_id, spend, transaction_date.
-- @setup CREATE OR REPLACE TEMP VIEW transactions AS SELECT * FROM VALUES (111, 100.5D, TIMESTAMP'2022-01-08 12:00:00'), (111, 55.0D, TIMESTAMP'2022-01-10 12:00:00'), (121, 36.0D, TIMESTAMP'2022-01-18 12:00:00'), (145, 24.99D, TIMESTAMP'2022-01-26 12:00:00'), (111, 89.6D, TIMESTAMP'2022-02-05 12:00:00') AS t(user_id, spend, transaction_date)
SELECT user_id, spend, transaction_date FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY transaction_date) AS rn FROM transactions) t WHERE rn = 3;

-- @question 18.23
-- @text The second highest salary overall, shown once.
-- @setup CREATE OR REPLACE TEMP VIEW pay AS SELECT * FROM VALUES (1, 'Emma Thompson', 3800, 1, 6), (2, 'Daniel Rodriguez', 2230, 1, 7), (3, 'Olivia Smith', 2000, 1, 8), (4, 'Aakash', 2000, 2, 8), (4, 'Nikhil', 4000, 2, 8), (4, 'Olivia Smith', 3000, 2, 8) AS t(employee_id, name, salary, department_id, manager_id)
SELECT DISTINCT salary FROM (SELECT salary, DENSE_RANK() OVER (ORDER BY salary DESC) AS r FROM pay) t WHERE r = 2;

-- @question 18.24
-- @text Per age group: percent of time spent sending and opening snaps (only 'send' and 'open' count), 2 decimals.
-- @setup CREATE OR REPLACE TEMP VIEW snaps AS SELECT * FROM VALUES (7274, 123, 'open', 4.5D, TIMESTAMP'2022-06-22 12:00:00'), (2425, 123, 'send', 3.5D, TIMESTAMP'2022-06-22 12:00:00'), (1413, 456, 'send', 5.67D, TIMESTAMP'2022-06-23 12:00:00'), (1414, 789, 'chat', 11.0D, TIMESTAMP'2022-06-25 12:00:00'), (2536, 456, 'open', 3.0D, TIMESTAMP'2022-06-25 12:00:00') AS t(activity_id, user_id, activity_type, time_spent, activity_date)
-- @setup CREATE OR REPLACE TEMP VIEW age_groups AS SELECT * FROM VALUES (123, '31-35'), (456, '26-30'), (789, '21-25') AS t(user_id, age_bucket)
SELECT a.age_bucket,
   ROUND(100.0 * SUM(CASE WHEN activity_type = 'send' THEN time_spent ELSE 0 END) / SUM(time_spent), 2) AS send_perc,
   ROUND(100.0 * SUM(CASE WHEN activity_type = 'open' THEN time_spent ELSE 0 END) / SUM(time_spent), 2) AS open_perc
 FROM snaps s JOIN age_groups a ON s.user_id = a.user_id WHERE activity_type IN ('send', 'open') GROUP BY a.age_bucket;

-- @question 18.25
-- @text 3-day rolling average of tweet_count per user (current and 2 previous rows), 2 decimals.
-- @setup CREATE OR REPLACE TEMP VIEW tweet_counts AS SELECT * FROM VALUES (111, TIMESTAMP'2022-06-01 00:00:00', 2), (111, TIMESTAMP'2022-06-02 00:00:00', 1), (111, TIMESTAMP'2022-06-03 00:00:00', 3), (111, TIMESTAMP'2022-06-04 00:00:00', 4), (111, TIMESTAMP'2022-06-05 00:00:00', 5), (114, TIMESTAMP'2022-06-03 00:00:00', 3), (114, TIMESTAMP'2022-06-04 00:00:00', 4), (114, TIMESTAMP'2022-06-05 00:00:00', 5) AS t(user_id, tweet_date, tweet_count)
SELECT user_id, tweet_date, ROUND(AVG(tweet_count) OVER (PARTITION BY user_id ORDER BY tweet_date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 2) AS rolling_avg FROM tweet_counts;

-- @question 18.26
-- @text Top 2 products by total spend in each category in 2022: category, product, total_spend.
-- @setup CREATE OR REPLACE TEMP VIEW product_spend AS SELECT * FROM VALUES ('appliance', 'refrigerator', 165, 246.0D, TIMESTAMP'2021-12-26 12:00:00'), ('appliance', 'refrigerator', 123, 299.99D, TIMESTAMP'2022-03-02 12:00:00'), ('appliance', 'washing machine', 123, 219.8D, TIMESTAMP'2022-03-02 12:00:00'), ('electronics', 'vacuum', 178, 152.0D, TIMESTAMP'2022-04-05 12:00:00'), ('electronics', 'wireless headset', 156, 249.9D, TIMESTAMP'2022-07-08 12:00:00'), ('electronics', 'vacuum', 145, 189.0D, TIMESTAMP'2022-07-15 12:00:00') AS t(category, product, user_id, spend, transaction_date)
SELECT category, product, ROUND(total_spend, 2) AS total_spend FROM (
   SELECT category, product, SUM(spend) AS total_spend, RANK() OVER (PARTITION BY category ORDER BY SUM(spend) DESC) AS r
   FROM product_spend WHERE year(transaction_date) = 2022 GROUP BY category, product) t WHERE r <= 2;

-- @question 18.27
-- @text Top 3 salaries per department (ties share a rank): department_name, employee_name, salary; by department, salary high to low, name.
-- @setup CREATE OR REPLACE TEMP VIEW dept_staff AS SELECT * FROM VALUES (1, 'Emma Thompson', 3800, 1, 6), (2, 'Daniel Rodriguez', 2230, 1, 7), (3, 'Olivia Smith', 2000, 1, 8), (4, 'Noah Johnson', 6800, 2, 9), (5, 'Sophia Martinez', 1750, 1, 11), (6, 'Liam Brown', 13000, 3, NULL), (7, 'Ava Garcia', 12500, 3, NULL), (8, 'William Davis', 6800, 2, NULL), (9, 'Isabella Wilson', 11000, 3, NULL), (10, 'James Anderson', 4000, 1, 11), (11, 'Aaron Cole', 3800, 1, 6) AS t(employee_id, employee_name, salary, department_id, manager_id)
-- @setup CREATE OR REPLACE TEMP VIEW departments AS SELECT * FROM VALUES (1, 'Data Analytics'), (2, 'Data Science') AS t(department_id, department_name)
-- @order 1 2 3
SELECT department_name, employee_name, salary FROM (SELECT d.department_name, e.employee_name, e.salary,
   DENSE_RANK() OVER (PARTITION BY e.department_id ORDER BY e.salary DESC) AS r
   FROM dept_staff e JOIN departments d ON e.department_id = d.department_id) t
 WHERE r <= 3 ORDER BY department_name, salary DESC, employee_name;

-- @question 18.28
-- @text Top 5 artists by number of appearances in the song chart Top 10: artist_name and dense rank.
-- @setup CREATE OR REPLACE TEMP VIEW artists AS SELECT * FROM VALUES (101, 'Ed Sheeran', 'Warner Music Group'), (120, 'Drake', 'Warner Music Group'), (125, 'Bad Bunny', 'Rimas Entertainment') AS t(artist_id, artist_name, label_owner)
-- @setup CREATE OR REPLACE TEMP VIEW songs AS SELECT * FROM VALUES (55511, 101, 'Perfect'), (45202, 101, 'Shape of You'), (22222, 120, 'One Dance'), (19960, 120, 'Hotline Bling') AS t(song_id, artist_id, name)
-- @setup CREATE OR REPLACE TEMP VIEW song_rank AS SELECT * FROM VALUES (1, 45202, 5), (3, 45202, 2), (1, 19960, 3), (9, 19960, 15) AS t(day, song_id, rank)
SELECT artist_name, artist_rank FROM (SELECT a.artist_name, DENSE_RANK() OVER (ORDER BY COUNT(*) DESC) AS artist_rank
   FROM artists a JOIN songs s ON a.artist_id = s.artist_id JOIN song_rank r ON s.song_id = r.song_id
   WHERE r.rank <= 10 GROUP BY a.artist_name) t WHERE artist_rank <= 5;

-- @question 18.29
-- @text Activation rate: share of users in emails who have a 'Confirmed' text, 2 decimals (a fraction, not percent).
-- @setup CREATE OR REPLACE TEMP VIEW emails AS SELECT * FROM VALUES (125, 7771, TIMESTAMP'2022-06-14 00:00:00'), (236, 6950, TIMESTAMP'2022-07-01 00:00:00'), (433, 1052, TIMESTAMP'2022-07-09 00:00:00') AS t(email_id, user_id, signup_date)
-- @setup CREATE OR REPLACE TEMP VIEW confirmations AS SELECT * FROM VALUES (6878, 125, 'Confirmed'), (6920, 236, 'Not Confirmed'), (6994, 236, 'Confirmed') AS t(text_id, email_id, signup_action)
SELECT ROUND(COUNT(DISTINCT c.email_id) / COUNT(DISTINCT e.email_id), 2) AS activation_rate FROM emails e LEFT JOIN confirmations c ON e.email_id = c.email_id AND c.signup_action = 'Confirmed';

-- @question 18.30
-- @text Supercloud customers: those who bought from every product category.
-- @setup CREATE OR REPLACE TEMP VIEW contracts AS SELECT * FROM VALUES (1, 1, 1000), (1, 6, 2000), (1, 5, 1500), (2, 2, 3000), (2, 6, 2000) AS t(customer_id, product_id, amount)
-- @setup CREATE OR REPLACE TEMP VIEW azure_products AS SELECT * FROM VALUES (1, 'Analytics', 'Azure Databricks'), (2, 'Analytics', 'Azure Stream Analytics'), (4, 'Containers', 'Azure Kubernetes Service'), (5, 'Containers', 'Azure Service Fabric'), (6, 'Compute', 'Virtual Machines'), (7, 'Compute', 'Azure Functions') AS t(product_id, product_category, product_name)
SELECT c.customer_id FROM contracts c JOIN azure_products p ON c.product_id = p.product_id GROUP BY c.customer_id
 HAVING COUNT(DISTINCT p.product_category) = (SELECT COUNT(DISTINCT product_category) FROM azure_products);

-- @question 18.31
-- @text Per day: sum of the odd-numbered (1st, 3rd, ...) and even-numbered measurements, in time order.
-- @setup CREATE OR REPLACE TEMP VIEW measurements AS SELECT * FROM VALUES (131233, 1109.51D, TIMESTAMP'2022-07-10 09:00:00'), (135211, 1662.74D, TIMESTAMP'2022-07-10 11:00:00'), (523542, 1246.24D, TIMESTAMP'2022-07-10 13:15:00'), (143562, 1124.5D, TIMESTAMP'2022-07-11 15:00:00'), (346462, 1234.14D, TIMESTAMP'2022-07-11 16:45:00') AS t(measurement_id, measurement_value, measurement_time)
-- @order 1
SELECT CAST(measurement_time AS DATE) AS measurement_day,
   ROUND(SUM(CASE WHEN n % 2 = 1 THEN measurement_value ELSE 0 END), 2) AS odd_sum,
   ROUND(SUM(CASE WHEN n % 2 = 0 THEN measurement_value ELSE 0 END), 2) AS even_sum
 FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY CAST(measurement_time AS DATE) ORDER BY measurement_time) AS n FROM measurements) t
 GROUP BY 1 ORDER BY 1;

-- @question 18.32
-- @text For each user's most recent transaction date: transaction_date, user_id, number of products; oldest date first.
-- @setup CREATE OR REPLACE TEMP VIEW purchases AS SELECT * FROM VALUES (3673, 123, 68.9D, TIMESTAMP'2022-07-08 12:00:00'), (9623, 123, 274.1D, TIMESTAMP'2022-07-08 12:00:00'), (1467, 115, 19.9D, TIMESTAMP'2022-07-08 12:00:00'), (2513, 159, 25.0D, TIMESTAMP'2022-07-08 12:00:00'), (1452, 159, 74.5D, TIMESTAMP'2022-07-10 12:00:00') AS t(product_id, user_id, spend, transaction_date)
-- @order 1
SELECT transaction_date, user_id, COUNT(product_id) AS purchase_count FROM (
   SELECT *, RANK() OVER (PARTITION BY user_id ORDER BY transaction_date DESC) AS r FROM purchases) t
 WHERE r = 1 GROUP BY transaction_date, user_id ORDER BY transaction_date;

-- @question 18.33
-- @text The mode: item_count value(s) with the highest order_occurrences, ascending.
-- @setup CREATE OR REPLACE TEMP VIEW item_modes AS SELECT * FROM VALUES (1, 500), (2, 1000), (3, 800) AS t(item_count, order_occurrences)
-- @order 1
SELECT item_count AS mode FROM item_modes WHERE order_occurrences = (SELECT MAX(order_occurrences) FROM item_modes) ORDER BY mode;

-- @question 18.34
-- @text Cards issued in each card's launch month (its earliest record), biggest first.
-- @setup CREATE OR REPLACE TEMP VIEW card_launches AS SELECT * FROM VALUES (1, 2021, 'Chase Sapphire Reserve', 170000), (2, 2021, 'Chase Sapphire Reserve', 175000), (3, 2021, 'Chase Sapphire Reserve', 180000), (3, 2021, 'Chase Freedom Flex', 65000), (4, 2021, 'Chase Freedom Flex', 70000) AS t(issue_month, issue_year, card_name, issued_amount)
-- @order 2
SELECT card_name, issued_amount FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY card_name ORDER BY issue_year, issue_month) AS rn FROM card_launches) t WHERE rn = 1 ORDER BY issued_amount DESC;

-- @question 18.35
-- @text What percent of phone calls are international (caller and receiver countries differ)? 1 decimal.
-- @setup CREATE OR REPLACE TEMP VIEW phone_calls AS SELECT * FROM VALUES (1, 2, TIMESTAMP'2022-07-04 10:13:49'), (1, 5, TIMESTAMP'2022-08-21 23:54:56'), (5, 1, TIMESTAMP'2022-05-13 17:24:06'), (5, 6, TIMESTAMP'2022-03-18 12:11:49'), (5, 6, TIMESTAMP'2022-03-18 12:11:56'), (5, 6, TIMESTAMP'2022-03-18 12:11:59') AS t(caller_id, receiver_id, call_time)
-- @setup CREATE OR REPLACE TEMP VIEW phone_info AS SELECT * FROM VALUES (1, 'US', 'Verizon', '+1-212-897-1964'), (2, 'US', 'Verizon', '+1-703-346-9529'), (3, 'US', 'Verizon', '+1-650-828-4774'), (4, 'US', 'Verizon', '+1-415-224-6663'), (5, 'IN', 'Vodafone', '+91 7503-907302'), (6, 'IN', 'Vodafone', '+91 2287-664895') AS t(caller_id, country_id, network, phone_number)
SELECT ROUND(100.0 * COUNT_IF(a.country_id <> b.country_id) / COUNT(*), 1) AS international_pct FROM phone_calls c
 JOIN phone_info a ON c.caller_id = a.caller_id JOIN phone_info b ON c.receiver_id = b.caller_id;

-- @question 18.36
-- @text Per ticker: the month ('Mon-yyyy') of the highest open and that price, then the month of the lowest open and that price.
-- @setup CREATE OR REPLACE TEMP VIEW stock_prices AS SELECT * FROM VALUES (TIMESTAMP'2023-01-31 00:00:00', 'AAPL', 142.28D, 144.34D, 142.7D, 144.29D), (TIMESTAMP'2023-02-28 00:00:00', 'AAPL', 146.83D, 149.08D, 147.05D, 147.41D), (TIMESTAMP'2023-03-31 00:00:00', 'AAPL', 161.91D, 165.0D, 162.44D, 164.9D), (TIMESTAMP'2023-04-30 00:00:00', 'AAPL', 167.88D, 169.85D, 168.49D, 169.68D), (TIMESTAMP'2023-05-31 00:00:00', 'AAPL', 176.76D, 179.35D, 177.33D, 177.25D) AS t(trade_date, ticker, open, high, low, close)
-- @order 1
SELECT ticker, date_format(max_by(trade_date, open), 'MMM-yyyy') AS highest_mth, MAX(open) AS highest_open,
   date_format(min_by(trade_date, open), 'MMM-yyyy') AS lowest_mth, MIN(open) AS lowest_open
 FROM stock_prices GROUP BY ticker ORDER BY ticker;

-- @question 18.37
-- @text Percent of calls with no category (NULL, empty or 'n/a'), 1 decimal.
-- @setup CREATE OR REPLACE TEMP VIEW support_calls AS SELECT * FROM VALUES (1, 'f1d012f9-9d02-4966-a968-bf6c5bc9a9fe', 'emergency assistance', TIMESTAMP'2023-04-13 19:16:53', 144), (1, '41ce8fb6-1ddd-4f50-ac31-07bfcce6aaab', 'authorisation', TIMESTAMP'2023-05-25 09:09:30', 815), (2, '9b1af84b-eedb-4c21-9730-6f099cc2cc5e', 'n/a', TIMESTAMP'2023-01-26 01:21:27', 992), (2, '8471a3d4-6fc7-4bb2-9fc7-4583e3638a9e', 'emergency assistance', TIMESTAMP'2023-03-09 10:58:54', 128), (2, '38208fae-bad0-49bf-99aa-7842ba2e37bc', NULL, TIMESTAMP'2023-06-05 07:35:43', 619) AS t(policy_holder_id, case_id, call_category, call_date, call_duration_secs)
SELECT ROUND(100.0 * COUNT_IF(call_category IS NULL OR call_category IN ('', 'n/a')) / COUNT(*), 1) AS uncategorised_pct FROM support_calls;

-- @question 18.39
-- @text Items were swapped with the next row. Return order_id with the correct item (a last odd row stays).
-- @setup CREATE OR REPLACE TEMP VIEW food_orders AS SELECT * FROM VALUES (1, 'Chow Mein'), (2, 'Pizza'), (3, 'Pad Thai'), (4, 'Butter Chicken'), (5, 'Eggrolls'), (6, 'Burger'), (7, 'Tandoori Chicken') AS t(order_id, item)
SELECT order_id, CASE WHEN order_id % 2 = 0 THEN LAG(item) OVER (ORDER BY order_id)
   ELSE COALESCE(LEAD(item) OVER (ORDER BY order_id), item) END AS item FROM food_orders;

-- @question 18.40
-- @text Compare March and April 2024 pay: employee_id, name, March amount, April amount, 'Increased', 'Decreased' or 'Same'.
-- @setup CREATE OR REPLACE TEMP VIEW payroll_staff AS SELECT * FROM VALUES (1, 'Emma Thompson', 3800, 1, 6), (2, 'Daniel Rodriguez', 2230, 1, 7), (3, 'Olivia Smith', 7000, 2, 8), (4, 'James Johnson', 5000, 2, 8), (5, 'Sophia Martinez', 1750, 3, 11), (6, 'Michael Brown', 4500, 3, 11), (7, 'Isabella Garcia', 6000, 4, 12), (8, 'Ethan Davis', 3000, 4, 12), (9, 'Ava Wilson', 7500, 5, 13), (10, 'Alexander Lee', 2900, 5, 13) AS t(employee_id, name, salary, department_id, manager_id)
-- @setup CREATE OR REPLACE TEMP VIEW salary_payments AS SELECT * FROM VALUES (1, 1, 3800, DATE'2024-03-31'), (2, 2, 2230, DATE'2024-03-31'), (3, 3, 7000, DATE'2024-03-31'), (4, 4, 6800, DATE'2024-03-31'), (5, 5, 1750, DATE'2024-03-31'), (6, 6, 4500, DATE'2024-03-31'), (7, 7, 6000, DATE'2024-03-31'), (8, 8, 3000, DATE'2024-03-31'), (9, 9, 7500, DATE'2024-03-31'), (10, 10, 2900, DATE'2024-03-31'), (11, 1, 4000, DATE'2024-04-30'), (12, 2, 2100, DATE'2024-04-30'), (13, 3, 7000, DATE'2024-04-30'), (14, 4, 6800, DATE'2024-04-30'), (15, 5, 1750, DATE'2024-04-30'), (16, 6, 4500, DATE'2024-04-30'), (17, 7, 6000, DATE'2024-04-30'), (18, 8, 3000, DATE'2024-04-30'), (19, 9, 7500, DATE'2024-04-30'), (20, 10, 2900, DATE'2024-04-30') AS t(salary_id, employee_id, amount, payment_date)
WITH p AS (SELECT employee_id, SUM(CASE WHEN month(payment_date) = 3 THEN amount END) AS march,
   SUM(CASE WHEN month(payment_date) = 4 THEN amount END) AS april FROM salary_payments WHERE year(payment_date) = 2024 GROUP BY employee_id)
 SELECT e.employee_id, e.name, march AS salary_march_2024, april AS salary_april_2024,
   CASE WHEN april > march THEN 'Increased' WHEN april < march THEN 'Decreased' ELSE 'Same' END AS salary_change_status
 FROM p JOIN payroll_staff e ON e.employee_id = p.employee_id;

-- @question 18.41
-- @text Users active in June 2022 who were also active in May 2022: return the month number (6) and the count.
-- @setup CREATE OR REPLACE TEMP VIEW user_actions AS SELECT * FROM VALUES (445, 7765, 'sign-in', TIMESTAMP'2022-05-31 12:00:00'), (742, 6458, 'sign-in', TIMESTAMP'2022-06-03 12:00:00'), (445, 3634, 'like', TIMESTAMP'2022-06-05 12:00:00'), (742, 1374, 'comment', TIMESTAMP'2022-06-05 12:00:00'), (648, 3124, 'like', TIMESTAMP'2022-06-18 12:00:00') AS t(user_id, event_id, event_type, event_date)
SELECT 6 AS mth, COUNT(DISTINCT a.user_id) AS monthly_active_users FROM user_actions a LEFT SEMI JOIN user_actions b
 ON a.user_id = b.user_id AND b.event_date >= '2022-05-01' AND b.event_date < '2022-06-01'
 WHERE a.event_date >= '2022-06-01' AND a.event_date < '2022-07-01';

-- @question 18.42
-- @text Average salary and maximum age per department, including empty departments, by department_name.
-- @setup CREATE OR REPLACE TEMP VIEW hr_staff AS SELECT * FROM VALUES (1, 'Alice', 101, DATE'2020-01-15', 70000, 29), (2, 'Bob', 102, DATE'2018-06-23', 60000, 35), (3, 'Charlie', 101, DATE'2019-07-01', 90000, 42), (4, 'David', 103, DATE'2021-03-12', 50000, 24), (5, 'Eve', 102, DATE'2020-09-10', 75000, 30) AS t(emp_id, name, department_id, hire_date, salary, age)
-- @setup CREATE OR REPLACE TEMP VIEW hr_departments AS SELECT * FROM VALUES (101, 'Engineering', 'New York'), (102, 'Marketing', 'San Francisco'), (103, 'Sales', 'Chicago') AS t(department_id, department_name, location)
-- @order 1
SELECT d.department_name, AVG(e.salary) AS avg_salary, MAX(e.age) AS max_age FROM hr_departments d LEFT JOIN hr_staff e ON d.department_id = e.department_id GROUP BY d.department_name ORDER BY d.department_name;

-- @section LEVEL 19: MORE INTERVIEW QUESTIONS (same data as your notebook)

-- @question 19.1
-- @text Per sender: messages sent and number of distinct receivers.
-- @setup CREATE OR REPLACE TEMP VIEW messages AS SELECT * FROM VALUES (901, 3601, 4500, 'You up?', TIMESTAMP'2022-08-03 00:00:00'), (902, 4500, 3601, 'Only if you\'re buying', TIMESTAMP'2022-08-03 00:00:00'), (743, 3601, 8752, 'Let\'s take this offline', TIMESTAMP'2022-06-14 00:00:00'), (922, 3601, 4500, 'Get on the call', TIMESTAMP'2022-08-10 00:00:00') AS t(message_id, sender_id, receiver_id, content, sent_date)
SELECT sender_id, COUNT(*) AS sent, COUNT(DISTINCT receiver_id) AS receivers FROM messages GROUP BY sender_id;

-- @question 19.2
-- @text Each user's total completed trade value (quantity * price), including users with none as 0.
-- @setup CREATE OR REPLACE TEMP VIEW trades AS SELECT * FROM VALUES (100101, 111, 10, 'Cancelled', TIMESTAMP'2022-08-17 12:00:00', 9.8D), (100102, 111, 10, 'Completed', TIMESTAMP'2022-08-17 12:00:00', 10.0D), (100259, 148, 35, 'Completed', TIMESTAMP'2022-08-25 12:00:00', 5.1D), (100264, 148, 40, 'Completed', TIMESTAMP'2022-08-26 12:00:00', 4.8D), (100305, 300, 15, 'Completed', TIMESTAMP'2022-09-05 12:00:00', 10.0D), (100400, 178, 32, 'Completed', TIMESTAMP'2022-09-17 12:00:00', 12.0D), (100565, 265, 2, 'Completed', TIMESTAMP'2022-09-27 12:00:00', 8.7D) AS t(order_id, user_id, quantity, status, trade_date, price)
-- @setup CREATE OR REPLACE TEMP VIEW users AS SELECT * FROM VALUES (111, 'San Francisco', 'rrok10@gmail.com', TIMESTAMP'2021-08-03 12:00:00'), (148, 'Boston', 'sailor9820@gmail.com', TIMESTAMP'2021-08-20 12:00:00'), (178, 'San Francisco', 'harrypotterfan182@gmail.com', TIMESTAMP'2022-01-05 12:00:00'), (265, 'Denver', 'shadower_@hotmail.com', TIMESTAMP'2022-02-26 12:00:00'), (300, 'San Francisco', 'houstoncowboy1122@hotmail.com', TIMESTAMP'2022-06-30 12:00:00') AS t(user_id, city, email, signup_date)
SELECT u.user_id, ROUND(COALESCE(SUM(t.quantity * t.price), 0), 2) AS total_value FROM users u LEFT JOIN trades t ON t.user_id = u.user_id AND t.status = 'Completed' GROUP BY u.user_id;

-- @question 19.3
-- @text Each product's latest review: product_id, stars, submit_date.
-- @setup CREATE OR REPLACE TEMP VIEW reviews AS SELECT * FROM VALUES (6171, 123, TIMESTAMP'2022-06-08 00:00:00', 50001, 4), (7802, 265, TIMESTAMP'2022-06-10 00:00:00', 69852, 4), (5293, 362, TIMESTAMP'2022-06-18 00:00:00', 50001, 3), (6352, 192, TIMESTAMP'2022-07-26 00:00:00', 69852, 3), (4517, 981, TIMESTAMP'2022-07-05 00:00:00', 69852, 2) AS t(review_id, user_id, submit_date, product_id, stars)
SELECT product_id, max_by(stars, submit_date) AS stars, MAX(submit_date) AS submit_date FROM reviews GROUP BY product_id;

-- @question 19.4
-- @text Each manufacturer's share of total sales in percent, 1 decimal.
-- @setup CREATE OR REPLACE TEMP VIEW pharmacy_sales AS SELECT * FROM VALUES (9, 37410, 293452.54D, 208876.01D, 'Eli Lilly', 'Zyprexa'), (34, 94698, 600997.19D, 521182.16D, 'AstraZeneca', 'Surmontil'), (61, 77023, 500101.61D, 419174.97D, 'Biogen', 'Varicose Relief'), (136, 144814, 1084258.0D, 1006447.73D, 'Biogen', 'Burkhart') AS t(product_id, units_sold, total_sales, cogs, manufacturer, drug)
SELECT manufacturer, ROUND(100.0 * SUM(total_sales) / SUM(SUM(total_sales)) OVER (), 1) AS share_pct FROM pharmacy_sales GROUP BY manufacturer;

-- @question 19.5
-- @text Per user: days between each transaction and the previous one (skip first transactions).
-- @setup CREATE OR REPLACE TEMP VIEW transactions AS SELECT * FROM VALUES (111, 100.5D, TIMESTAMP'2022-01-08 12:00:00'), (111, 55.0D, TIMESTAMP'2022-01-10 12:00:00'), (121, 36.0D, TIMESTAMP'2022-01-18 12:00:00'), (145, 24.99D, TIMESTAMP'2022-01-26 12:00:00'), (111, 89.6D, TIMESTAMP'2022-02-05 12:00:00') AS t(user_id, spend, transaction_date)
SELECT user_id, transaction_date, days FROM (SELECT user_id, transaction_date, datediff(transaction_date, LAG(transaction_date) OVER (PARTITION BY user_id ORDER BY transaction_date)) AS days FROM transactions) t WHERE days IS NOT NULL;

-- @question 19.6
-- @text Running total of tweet_count per user by date.
-- @setup CREATE OR REPLACE TEMP VIEW tweet_counts AS SELECT * FROM VALUES (111, TIMESTAMP'2022-06-01 00:00:00', 2), (111, TIMESTAMP'2022-06-02 00:00:00', 1), (111, TIMESTAMP'2022-06-03 00:00:00', 3), (111, TIMESTAMP'2022-06-04 00:00:00', 4), (111, TIMESTAMP'2022-06-05 00:00:00', 5), (114, TIMESTAMP'2022-06-03 00:00:00', 3), (114, TIMESTAMP'2022-06-04 00:00:00', 4), (114, TIMESTAMP'2022-06-05 00:00:00', 5) AS t(user_id, tweet_date, tweet_count)
SELECT user_id, tweet_date, SUM(tweet_count) OVER (PARTITION BY user_id ORDER BY tweet_date) AS running_total FROM tweet_counts;

-- @question 19.7
-- @text Product categories that customer 2 has NOT bought from.
-- @setup CREATE OR REPLACE TEMP VIEW contracts AS SELECT * FROM VALUES (1, 1, 1000), (1, 6, 2000), (1, 5, 1500), (2, 2, 3000), (2, 6, 2000) AS t(customer_id, product_id, amount)
-- @setup CREATE OR REPLACE TEMP VIEW azure_products AS SELECT * FROM VALUES (1, 'Analytics', 'Azure Databricks'), (2, 'Analytics', 'Azure Stream Analytics'), (4, 'Containers', 'Azure Kubernetes Service'), (5, 'Containers', 'Azure Service Fabric'), (6, 'Compute', 'Virtual Machines'), (7, 'Compute', 'Azure Functions') AS t(product_id, product_category, product_name)
SELECT DISTINCT product_category FROM azure_products EXCEPT SELECT p.product_category FROM contracts c JOIN azure_products p ON c.product_id = p.product_id WHERE c.customer_id = 2;

-- @question 19.8
-- @text Calls made per caller country.
-- @setup CREATE OR REPLACE TEMP VIEW phone_calls AS SELECT * FROM VALUES (1, 2, TIMESTAMP'2022-07-04 10:13:49'), (1, 5, TIMESTAMP'2022-08-21 23:54:56'), (5, 1, TIMESTAMP'2022-05-13 17:24:06'), (5, 6, TIMESTAMP'2022-03-18 12:11:49'), (5, 6, TIMESTAMP'2022-03-18 12:11:56'), (5, 6, TIMESTAMP'2022-03-18 12:11:59') AS t(caller_id, receiver_id, call_time)
-- @setup CREATE OR REPLACE TEMP VIEW phone_info AS SELECT * FROM VALUES (1, 'US', 'Verizon', '+1-212-897-1964'), (2, 'US', 'Verizon', '+1-703-346-9529'), (3, 'US', 'Verizon', '+1-650-828-4774'), (4, 'US', 'Verizon', '+1-415-224-6663'), (5, 'IN', 'Vodafone', '+91 7503-907302'), (6, 'IN', 'Vodafone', '+91 2287-664895') AS t(caller_id, country_id, network, phone_number)
SELECT i.country_id, COUNT(*) AS calls FROM phone_calls c JOIN phone_info i ON c.caller_id = i.caller_id GROUP BY i.country_id;

-- @question 19.9
-- @text Total payroll per department in April 2024.
-- @setup CREATE OR REPLACE TEMP VIEW payroll_staff AS SELECT * FROM VALUES (1, 'Emma Thompson', 3800, 1, 6), (2, 'Daniel Rodriguez', 2230, 1, 7), (3, 'Olivia Smith', 7000, 2, 8), (4, 'James Johnson', 5000, 2, 8), (5, 'Sophia Martinez', 1750, 3, 11), (6, 'Michael Brown', 4500, 3, 11), (7, 'Isabella Garcia', 6000, 4, 12), (8, 'Ethan Davis', 3000, 4, 12), (9, 'Ava Wilson', 7500, 5, 13), (10, 'Alexander Lee', 2900, 5, 13) AS t(employee_id, name, salary, department_id, manager_id)
-- @setup CREATE OR REPLACE TEMP VIEW salary_payments AS SELECT * FROM VALUES (1, 1, 3800, DATE'2024-03-31'), (2, 2, 2230, DATE'2024-03-31'), (3, 3, 7000, DATE'2024-03-31'), (4, 4, 6800, DATE'2024-03-31'), (5, 5, 1750, DATE'2024-03-31'), (6, 6, 4500, DATE'2024-03-31'), (7, 7, 6000, DATE'2024-03-31'), (8, 8, 3000, DATE'2024-03-31'), (9, 9, 7500, DATE'2024-03-31'), (10, 10, 2900, DATE'2024-03-31'), (11, 1, 4000, DATE'2024-04-30'), (12, 2, 2100, DATE'2024-04-30'), (13, 3, 7000, DATE'2024-04-30'), (14, 4, 6800, DATE'2024-04-30'), (15, 5, 1750, DATE'2024-04-30'), (16, 6, 4500, DATE'2024-04-30'), (17, 7, 6000, DATE'2024-04-30'), (18, 8, 3000, DATE'2024-04-30'), (19, 9, 7500, DATE'2024-04-30'), (20, 10, 2900, DATE'2024-04-30') AS t(salary_id, employee_id, amount, payment_date)
SELECT e.department_id, SUM(p.amount) AS april_total FROM salary_payments p JOIN payroll_staff e ON e.employee_id = p.employee_id WHERE p.payment_date >= '2024-04-01' AND p.payment_date < '2024-05-01' GROUP BY e.department_id;

-- @question 19.10
-- @text Departments whose average salary is above the company-wide average.
-- @setup CREATE OR REPLACE TEMP VIEW hr_staff AS SELECT * FROM VALUES (1, 'Alice', 101, DATE'2020-01-15', 70000, 29), (2, 'Bob', 102, DATE'2018-06-23', 60000, 35), (3, 'Charlie', 101, DATE'2019-07-01', 90000, 42), (4, 'David', 103, DATE'2021-03-12', 50000, 24), (5, 'Eve', 102, DATE'2020-09-10', 75000, 30) AS t(emp_id, name, department_id, hire_date, salary, age)
-- @setup CREATE OR REPLACE TEMP VIEW hr_departments AS SELECT * FROM VALUES (101, 'Engineering', 'New York'), (102, 'Marketing', 'San Francisco'), (103, 'Sales', 'Chicago') AS t(department_id, department_name, location)
SELECT d.department_name FROM hr_staff e JOIN hr_departments d ON e.department_id = d.department_id GROUP BY d.department_name HAVING AVG(e.salary) > (SELECT AVG(salary) FROM hr_staff);