# Power BI Dashboard Specification

This document details the data model, relationships, key measures (DAX), and visual layout for the Supply Chain Risk Intelligence Power BI dashboard.

## 1. Data Model (Star Schema)

The dashboard consumes data from the `gold` database schema.

```
       [dim_suppliers]                   [dim_routes]
             |                                |
             | (1:N)                          | (1:N)
             +-----> [fact_shipment_sla] <----+
             |               ^
             | (1:N)         | (1:N)
             |       [dim_calendar]
             |               |
             |               | (1:N)
             |               v
             +-----> [fact_inventory_health]
                             ^
                             | (1:N)
                     [dim_warehouses]
```

### Relationships:
1. `dim_suppliers[supplier_key] (1) -> fact_shipment_sla[supplier_key] (N)` (Active, Cascade)
2. `dim_warehouses[warehouse_key] (1) -> fact_inventory_health[warehouse_key] (N)` (Active, Cascade)
3. `dim_routes[route_key] (1) -> fact_shipment_sla[route_key] (N)` (Active, Cascade)
4. `dim_calendar[date_key] (1) -> fact_shipment_sla[scheduled_date_key] (N)` (Active)
5. `dim_calendar[date_key] (1) -> fact_inventory_health[date_key] (N)` (Active)

---

## 2. Calculated Measures (DAX)

Define these measures inside Power BI for operational analysis:

### Delivery SLA Adherence:
```dax
SLA Adherence % = 
DIVIDE(
    CALCULATE(COUNTROWS(fact_shipment_sla), fact_shipment_sla[sla_adhered] = 1),
    COUNTROWS(fact_shipment_sla),
    1.0
)
```

### Total Delayed Shipments:
```dax
Delayed Shipments = 
CALCULATE(COUNTROWS(fact_shipment_sla), fact_shipment_sla[is_delayed] = 1)
```

### Average Delay (Hours):
```dax
Avg Delay Hours = AVERAGE(fact_shipment_sla[delay_hours])
```

### Warehouse Utilization Rate:
```dax
Warehouse Utilization Rate % = 
AVERAGE(fact_inventory_health[utilization_percentage])
```

### Supplier Risk Score (Weighted):
```dax
Supplier Weighted Risk = 
AVERAGE(dim_suppliers[risk_rating])
```

### Purchase Order Volume Trends:
```dax
PO Volume YoY % = 
VAR PrevYear = CALCULATE(COUNT(fact_shipment_sla[shipment_id]), SAMEPERIODLASTYEAR(dim_calendar[date]))
VAR CurrYear = COUNT(fact_shipment_sla[shipment_id])
RETURN
DIVIDE(CurrYear - PrevYear, PrevYear, 0)
```

---

## 3. Visual Layout & Panels

The dashboard is structured into three dedicated tabs:

### Tab 1: Executive Overview (Risk & SLA)
*   **KPI Cards (Top Banner)**:
    *   SLA Adherence % (Target: >95%, Red if <90%)
    *   Active Delayed Shipments
    *   Average Route Risk Score
    *   Critical Supplier Alerts
*   **Main Visuals**:
    *   *Line Chart*: Purchase Order Trends vs Delivery Delays over Time.
    *   *Map Visual*: Shipment paths colored by weather risk level (Green = Normal, Yellow = Medium, Red = Extreme/High).
    *   *Bar Chart*: Supplier Performance Rank (SLA Adherence Rate vs Risk Category).

### Tab 2: Operations & Warehouse Health
*   **KPI Cards**:
    *   Overall Warehouse Utilization Rate %
    *   Overutilized Warehouses Count (>90% Capacity)
*   **Main Visuals**:
    *   *Gauge Charts*: Current Utilization vs Max capacity for Chicago, Dallas, LAX, and Atlanta hubs.
    *   *Heatmap Grid*: Daily Warehouse Utilization index.
    *   *Clustered Column*: Total Capacity vs Utilized Volume by Warehouse Region.

### Tab 3: Logistics & Route Efficiency
*   **KPI Cards**:
    *   Average Ship Speed (MPH)
    *   Weather Alerts Encountered (Current Week)
*   **Main Visuals**:
    *   *Scatter Plot*: Delay Hours (Y-axis) vs Weather Severity (X-axis) colored by Carrier.
    *   *Table Grid*: High-Risk Routes breakdown (Origin, Destination, Distance, Avg speed, Weather status, Active shipments count).

---

## 4. Theme & Color Guide

To maintain a premium, data-driven look, import this JSON theme into Power BI:

```json
{
  "name": "SupplyChainRiskDarkTheme",
  "dataColors": ["#20b2aa", "#f08080", "#ffa07a", "#ba55d3", "#4682b4", "#3cb371", "#ffd700"],
  "background": "#121212",
  "foreground": "#ffffff",
  "tableAccent": "#20b2aa"
}
```
*   **Primary Accent**: `#20b2aa` (Teal) - represents optimal operations.
*   **Alert High/Extreme**: `#f08080` (Coral/Red) - represents bottlenecks and critical risks.
*   **Warning/Medium**: `#ffa07a` (Orange) - represents emerging weather alerts.
