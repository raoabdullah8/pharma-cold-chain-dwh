"""Builds the 4 Grafana BI dashboards for the SDI (Sales & Demand Intelligence) data mart.

    python dashboards/build_bi_dashboards.py   ->  dashboards/grafana/json_bi/*.json

Design rules (Lecture 11 + a validated palette):
  * every dashboard starts from a decision and shows freshness (last refresh, latest batch, data through)
  * KPIs compare the latest quarter with the SAME quarter last year (sales are seasonal: Q1 peaks)
  * one colour per entity everywhere: Retail #338ced, E-commerce #e76624, Hospital #00a888
    (CVD-safe on Grafana's dark surface); single hue for magnitudes; status colours only for KPI state
  * sorted bars for comparisons, lines for time, a table for exact lookup / follow-up
  * widgets read the query layer (materialized views); the only exceptions are the four sales-profile panels
    on SDI 2 (promotion code / e-commerce delivery status are junk-dimension attributes that the monthly MV
    does not carry) - they join fact_sales to its dimensions directly and run in < 0.25 s
"""
import json
from pathlib import Path

OUT = Path(__file__).parent / "grafana" / "json_bi"
DS = {"type": "grafana-postgresql-datasource", "uid": "pharma-dwh"}

# ------------------------------------------------------------------ palette (validated, dark mode)
RETAIL, ECOM, HOSP = "#338ced", "#e76624", "#00a888"
MAG = "#338ced"            # single hue for magnitude
COLD = "#9887ef"           # cold-chain accent
GRAY = "#9c9c9c"           # forecast / reference
GOOD, WARN, SERIOUS, CRIT = "#0aac23", "#fbb315", "#f18a59", "#dc3c3d"
TEXT = {"mode": "fixed", "fixedColor": "text"}

CHANNEL_COLORS = [("Retail", RETAIL), ("E-commerce", ECOM), ("Hospital", HOSP)]

# ------------------------------------------------------------------ SQL fragments
CH = "business_channel IN ($channel)"
CAT = "disease_category IN ($category)"
HSP = "hospital_name IN ($hospital)"
TF = "$__timeFilter(month_start)"
CUR_Q = "(SELECT DATE_TRUNC('quarter', MAX(month_start)) FROM dwh.mv_sales_monthly)"
CUR_QH = "(SELECT DATE_TRUNC('quarter', MAX(month_start)) FROM dwh.mv_hospital_demand_monthly)"
LAST_RUN = "(SELECT ended_at FROM ops.pipeline_run WHERE status = 'SUCCESS' ORDER BY ended_at DESC LIMIT 1)"


def fixed(color):
    return {"mode": "fixed", "fixedColor": color}


def by_name(name, props):
    return {"matcher": {"id": "byName", "options": name}, "properties": props}


def color_override(name, color):
    return by_name(name, [{"id": "color", "value": fixed(color)}])


def channel_overrides():
    return [color_override(n, c) for n, c in CHANNEL_COLORS]


def thresholds(steps):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in steps]}


_pid = [0]


def panel(title, ptype, sql, x, y, w, h, fmt="table", options=None, defaults=None, overrides=None,
          description="", transformations=None, links=None):
    _pid[0] += 1
    d = dict(defaults or {})
    if links:
        d["links"] = links
    p = {"id": _pid[0], "title": title, "type": ptype, "datasource": DS, "description": description,
         "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": [{"refId": "A", "datasource": DS, "rawQuery": True, "editorMode": "code",
                      "format": fmt, "rawSql": sql}],
         "options": options or {}, "fieldConfig": {"defaults": d, "overrides": overrides or []}}
    if transformations:
        p["transformations"] = transformations
    return p


def stat(title, sql, x, y, w, h, unit=None, color=None, steps=None, decimals=None, description="",
         text_size=None, overrides=None, show_names=False):
    d = {"color": fixed(color) if color else ({"mode": "thresholds"} if steps else TEXT)}
    if unit:
        d["unit"] = unit
    if steps:
        d["thresholds"] = thresholds(steps)
    if decimals is not None:
        d["decimals"] = decimals
    opts = {"colorMode": "value", "graphMode": "none", "justifyMode": "center", "textMode": "value_and_name" if show_names else "value",
            "wideLayout": True, "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": "/.*/"}}
    if text_size:
        opts["text"] = {"valueSize": text_size, "titleSize": 12}
    return panel(title, "stat", sql, x, y, w, h, options=opts, defaults=d, description=description,
                 overrides=overrides)


def bars(title, sql, x, y, w, h, xfield, horizontal=True, unit=None, color=MAG, stacking="none",
         overrides=None, description="", links=None, show_value="always", legend=False):
    opts = {"orientation": "horizontal" if horizontal else "vertical", "xField": xfield, "showValue": show_value,
            "stacking": stacking, "barWidth": 0.7, "groupWidth": 0.75, "barRadius": 0.1,
            "legend": {"showLegend": legend, "displayMode": "list", "placement": "bottom"},
            "tooltip": {"mode": "multi", "sort": "desc"}, "xTickLabelRotation": 0, "fullHighlight": False}
    d = {"color": fixed(color), "custom": {"fillOpacity": 85, "lineWidth": 0, "gradientMode": "none",
                                           "axisSoftMin": 0}}
    if unit:
        d["unit"] = unit
    return panel(title, "barchart", sql, x, y, w, h, options=opts, defaults=d, overrides=overrides,
                 description=description, links=links)


def lines(title, sql, x, y, w, h, unit=None, overrides=None, description="", color=MAG, draw="line"):
    d = {"color": fixed(color),
         "custom": {"drawStyle": draw, "lineWidth": 2, "fillOpacity": 0 if draw == "line" else 80,
                    "pointSize": 5, "showPoints": "auto", "spanNulls": True, "axisSoftMin": 0,
                    "lineInterpolation": "linear", "barAlignment": 0}}
    if unit:
        d["unit"] = unit
    opts = {"legend": {"showLegend": True, "displayMode": "list", "placement": "bottom"},
            "tooltip": {"mode": "multi", "sort": "desc"}}
    return panel(title, "timeseries", sql, x, y, w, h, fmt="time_series", options=opts, defaults=d,
                 overrides=overrides, description=description)


def table(title, sql, x, y, w, h, overrides=None, description="", transformations=None, sort=None, defaults=None):
    opts = {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}}
    if sort:
        opts["sortBy"] = [{"displayName": sort, "desc": True}]
    d = {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}}
    d.update(defaults or {})
    return panel(title, "table", sql, x, y, w, h, options=opts, defaults=d, overrides=overrides,
                 description=description, transformations=transformations)


def text(content, x, y, w, h):
    _pid[0] += 1
    return {"id": _pid[0], "type": "text", "title": "", "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "options": {"mode": "markdown", "content": content}}


def gauge_cell(name, color=MAG, unit="percent"):
    return by_name(name, [{"id": "unit", "value": unit}, {"id": "min", "value": 0},
                          {"id": "custom.cellOptions", "value": {"type": "gauge", "mode": "basic",
                                                                 "valueDisplayMode": "text"}},
                          {"id": "color", "value": fixed(color)}])


# ------------------------------------------------------------------ template variables
def var(name, label, sql):
    return {"name": name, "label": label, "type": "query", "datasource": DS, "query": sql,
            "definition": sql, "refresh": 2, "multi": True, "includeAll": True,
            "current": {"selected": True, "text": ["All"], "value": ["$__all"]}, "sort": 1}


V_CHANNEL = var("channel", "Channel", "SELECT DISTINCT business_channel FROM dwh.dim_channel ORDER BY 1")
V_CATEGORY = var("category", "Therapeutic category",
                 "SELECT DISTINCT disease_category FROM dwh.dim_medicine WHERE medicine_sk <> -1 ORDER BY 1")
V_HOSPITAL = var("hospital", "Hospital",
                 "SELECT DISTINCT hospital_name FROM dwh.dim_hospital WHERE hospital_sk <> -1 ORDER BY 1")


def dashboard(uid, title, description, panels, variables):
    return {"uid": uid, "title": title, "description": description, "schemaVersion": 39, "version": 1,
            "editable": True, "graphTooltip": 1, "refresh": "30s",
            "time": {"from": "2023-01-01T00:00:00.000Z", "to": "now"},
            "timepicker": {"refresh_intervals": ["10s", "30s", "1m", "5m"]},
            "tags": ["pharma", "sdi-bi", "milestone2"],
            "links": [{"title": "SDI dashboards", "type": "dashboards", "tags": ["sdi-bi"], "asDropdown": False,
                       "includeVars": True, "keepTime": True, "targetBlank": False, "icon": "external link"}],
            "templating": {"list": variables}, "panels": panels}


# ------------------------------------------------------------------ shared freshness strip (y = 0)
def freshness(y=0):
    return [
        stat("Last successful refresh (PKT)",
             f"SELECT TO_CHAR({LAST_RUN} AT TIME ZONE 'Asia/Karachi', 'DD Mon YYYY HH24:MI') AS \"refreshed\"",
             0, y, 6, 3, text_size=22,
             description="End time of the latest SUCCESS run in ops.pipeline_run. Dashboards auto-refresh every 30 s."),
        stat("Latest batch loaded",
             "SELECT batch_id AS batch FROM ops.pipeline_run WHERE status='SUCCESS' ORDER BY ended_at DESC LIMIT 1",
             6, y, 6, 3, text_size=22, description="R0_BASE = 2023-2025 history; R1/R2 = oversampled refreshes."),
        stat("Data through",
             "SELECT TO_CHAR(MAX(month_start), 'Mon YYYY') AS \"through\" FROM dwh.mv_sales_monthly",
             12, y, 6, 3, text_size=22, description="Last month present in the sales fact."),
        stat("Reporting quarter (vs same quarter last year)",
             f"SELECT TO_CHAR({CUR_Q}, 'YYYY-\"Q\"Q') || '  vs  ' || TO_CHAR({CUR_Q} - INTERVAL '1 year', 'YYYY-\"Q\"Q') AS q",
             18, y, 6, 3, text_size=22,
             description="KPIs compare the latest quarter with the same quarter one year earlier, because sales "
                         "are strongly seasonal (January peak)."),
    ]


def yoy_sales(measure, alias):
    """Latest-quarter value + % change vs same quarter last year, honouring channel/category filters."""
    return (f"WITH s AS (SELECT DATE_TRUNC('quarter', month_start) AS q, SUM({measure}) AS v FROM dwh.mv_sales_monthly "
            f"WHERE {CH} AND {CAT} GROUP BY 1) "
            f"SELECT (SELECT v FROM s WHERE q = {CUR_Q}) AS \"{alias}\", "
            f"ROUND(100.0 * ((SELECT v FROM s WHERE q = {CUR_Q}) / NULLIF((SELECT v FROM s WHERE q = {CUR_Q} - INTERVAL '1 year'), 0) - 1), 1) AS \"vs LY %\"")


def yoy_override():
    return [by_name("vs LY %", [{"id": "unit", "value": "percent"}, {"id": "decimals", "value": 1},
                                {"id": "color", "value": {"mode": "thresholds"}},
                                {"id": "thresholds", "value": thresholds([(None, CRIT), (0, GOOD)])}])]


HOSP_LATEST = (f"FROM dwh.mv_hospital_demand_monthly WHERE {HSP} AND {CAT} "
               f"AND DATE_TRUNC('quarter', month_start) = {CUR_QH}")

# ============================================================== 1. Executive overview
_pid[0] = 0
exec_panels = freshness() + [
    stat("Net sales - latest quarter", yoy_sales("net_sales_usd", "Net sales"), 0, 3, 4, 5, unit="currencyUSD",
         decimals=0, overrides=yoy_override(), show_names=True, description="Booked net sales = SUM(net_sales_usd) = gross - discount, excl. tax. Includes e-commerce orders later returned to sender (~25 % of e-commerce); SDI 2 shows booked vs delivered."),
    stat("Gross margin - latest quarter", yoy_sales("gross_margin_usd", "Gross margin"), 4, 3, 4, 5,
         unit="currencyUSD", decimals=0, overrides=yoy_override(), show_names=True, description="net_sales - COGS (cost at sale)."),
    stat("Units sold - latest quarter", yoy_sales("units_sold", "Units"), 8, 3, 4, 5, unit="short",
         overrides=yoy_override(), show_names=True, description="Packs sold across the selected channels."),
    stat("Hospital fill rate", f"SELECT ROUND(100.0 * (1 - SUM(unfulfilled_packs)::numeric / NULLIF(SUM(requested_packs), 0)), 2) AS \"fill rate\" {HOSP_LATEST}",
         12, 3, 4, 5, unit="percent", decimals=2, steps=[(None, CRIT), (98, WARN), (99.5, GOOD)],
         description="1 - unfulfilled / requested packs, latest quarter. Target >= 99.5 %."),
    stat("Unfulfilled demand (packs)", f"SELECT SUM(unfulfilled_packs) AS packs {HOSP_LATEST}", 16, 3, 4, 5,
         unit="locale", decimals=0, steps=[(None, GOOD), (200, WARN), (600, CRIT)],
         description="Hospital demand that could not be supplied in the latest quarter (lost demand)."),
    stat("Forecast bias", f"SELECT ROUND(100.0 * (SUM(consumed_packs) - SUM(forecast_packs)) / NULLIF(SUM(forecast_packs), 0), 2) AS bias {HOSP_LATEST}",
         20, 3, 4, 5, unit="percent", decimals=2, steps=[(None, CRIT), (-5, WARN), (-2, GOOD), (2, WARN), (5, CRIT)],
         description="(consumed - forecast) / forecast. Positive = hospitals used more than forecast (under-forecast)."),
    lines("Net sales per month by channel",
          f"SELECT month_start AS time, business_channel AS metric, SUM(net_sales_usd) AS value FROM dwh.mv_sales_monthly "
          f"WHERE {TF} AND {CH} AND {CAT} GROUP BY 1, 2 ORDER BY 1",
          0, 8, 14, 9, unit="currencyUSD", overrides=channel_overrides(),
          description="Monthly net sales; January is the seasonal peak every year."),
    bars("Net sales by therapeutic category",
         f"SELECT disease_category AS category, SUM(net_sales_usd) AS \"net sales\" FROM dwh.mv_sales_monthly "
         f"WHERE {TF} AND {CH} AND {CAT} GROUP BY 1 ORDER BY 2 DESC",
         14, 8, 10, 9, "category", unit="currencyUSD"),
    lines("Unfulfilled hospital demand per quarter (packs)",
          f"SELECT DATE_TRUNC('quarter', month_start) AS time, SUM(unfulfilled_packs) AS \"unfulfilled packs\" "
          f"FROM dwh.mv_hospital_demand_monthly WHERE {TF} AND {HSP} AND {CAT} GROUP BY 1 ORDER BY 1",
          0, 17, 12, 8, unit="short", draw="bars", color=SERIOUS,
          description="Rising lost demand is the main supply risk in the SDI mart."),
    table("Where to act: largest unfulfilled demand, last 6 months",
          f"SELECT hospital_name AS hospital, disease_category AS category, SUM(unfulfilled_packs) AS \"unfulfilled packs\", "
          f"SUM(stockout_days) AS \"stockout days\", SUM(emergency_packs) AS \"emergency packs\" "
          f"FROM dwh.mv_hospital_demand_monthly WHERE month_start > (SELECT MAX(month_start) FROM dwh.mv_hospital_demand_monthly) - INTERVAL '6 months' "
          f"AND {HSP} AND {CAT} GROUP BY 1, 2 HAVING SUM(unfulfilled_packs) > 0 ORDER BY 3 DESC LIMIT 8",
          12, 17, 12, 8, overrides=[gauge_cell("unfulfilled packs", SERIOUS, "short")],
          description="Hospital x category pairs to review first. Open the Hospital dashboard for monthly detail."),
]
executive = dashboard("sdi-exec", "SDI 1 - Executive overview",
                      "Are sales and hospital supply on track this quarter, and where should we intervene?",
                      exec_panels, [V_CHANNEL, V_CATEGORY, V_HOSPITAL])

# ============================================================== 2. Channel revenue & margin
_pid[0] = 0
def pivot_channels(measure):
    return ", ".join(f"SUM({measure}) FILTER (WHERE business_channel = '{n}') AS \"{n}\"" for n, _ in CHANNEL_COLORS)


SF = ("FROM dwh.fact_sales f JOIN dwh.dim_date d ON d.date_key = f.sale_date_key "
      "JOIN dwh.dim_sales_profile p ON p.profile_key = f.profile_key "
      "JOIN dwh.dim_channel c ON c.channel_key = f.channel_key "
      "JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk "
      "WHERE $__timeFilter(d.full_date) AND m.disease_category IN ($category)")
PROMO = "COALESCE(NULLIF(p.promotion_code, ''), 'None')"
channel_panels = freshness() + [
    bars("Net sales by channel (selected period)",
         f"SELECT 'Net sales' AS m, {pivot_channels('net_sales_usd')} FROM dwh.mv_sales_monthly WHERE {TF} AND {CAT}",
         0, 3, 8, 7, "m", unit="currencyUSD", overrides=channel_overrides(), legend=True,
         description="Revenue split across Retail, Hospital and E-commerce."),
    bars("Gross margin $ by channel",
         f"SELECT 'Gross margin' AS m, {pivot_channels('gross_margin_usd')} FROM dwh.mv_sales_monthly WHERE {TF} AND {CAT}",
         8, 3, 8, 7, "m", unit="currencyUSD", overrides=channel_overrides(), legend=True),
    stat("Gross margin % by channel",
         f"SELECT " + ", ".join(f"ROUND(100 * SUM(gross_margin_usd) FILTER (WHERE business_channel = '{n}') / "
                                f"NULLIF(SUM(net_sales_usd) FILTER (WHERE business_channel = '{n}'), 0), 1) AS \"{n}\""
                                for n, _ in CHANNEL_COLORS) + f" FROM dwh.mv_sales_monthly WHERE {TF} AND {CAT}",
         16, 3, 8, 7, unit="percent", decimals=1, overrides=channel_overrides(), show_names=True,
         description="Margin rate is almost the same in every channel because promotions are spread evenly "
                     "across channels. What actually moves margin is the promotion code (see the promotion panels)."),
    stat("E-commerce: returned to sender",
         f"SELECT ROUND(100 * SUM(net_sales_usd) FILTER (WHERE p.ecommerce_delivery_status = 'Returned to sender') "
         f"/ NULLIF(SUM(net_sales_usd), 0), 1) AS \"% of e-commerce net sales\" {SF} AND c.business_channel = 'E-commerce'",
         0, 10, 5, 8, unit="percent", decimals=1, steps=[(None, GOOD), (5, WARN), (15, CRIT)], show_names=True,
         description="Share of e-commerce net sales whose parcel came back to the sender. The source still marks these "
                     "orders 'Completed', so booked net sales overstate revenue that actually reached patients."),
    stat("Booked vs delivered net sales",
         f"SELECT SUM(net_sales_usd) AS \"booked\", SUM(net_sales_usd) FILTER (WHERE p.ecommerce_delivery_status "
         f"<> 'Returned to sender') AS \"delivered\" {SF}",
         5, 10, 5, 8, unit="currencyUSD", decimals=0, show_names=True,
         description="Booked = every completed sale (the KPI on SDI 1). Delivered = booked minus e-commerce orders "
                     "returned to sender. Metric contract: report both until returns are netted in the fact."),
    bars("Promotion effect: gross margin % by promotion code",
         f"SELECT {PROMO} AS promotion, ROUND(100 * SUM(gross_margin_usd) / NULLIF(SUM(net_sales_usd), 0), 1) AS \"gross margin %\" "
         f"{SF} GROUP BY 1 ORDER BY 2 DESC",
         10, 10, 7, 8, "promotion", unit="percent", color=MAG,
         description="Every promotion cuts margin by its full discount (None 24.2 % -> ONLINE10 15.8 %)."),
    bars("Promotion effect: packs per sale (volume uplift?)",
         f"SELECT {PROMO} AS promotion, ROUND(AVG(quantity_sold_packs), 2) AS \"packs per sale\" "
         f"{SF} GROUP BY 1 ORDER BY 2 DESC",
         17, 10, 7, 8, "promotion", unit="short", color=GRAY,
         description="Flat bars = no volume uplift. Promotions give margin away without selling more packs per order."),
    bars("Net sales per quarter by channel (stacked)",
         f"SELECT TO_CHAR(DATE_TRUNC('quarter', month_start), 'YYYY-\"Q\"Q') AS quarter, {pivot_channels('net_sales_usd')} "
         f"FROM dwh.mv_sales_monthly WHERE {TF} AND {CAT} GROUP BY 1 ORDER BY 1",
         0, 18, 24, 9, "quarter", horizontal=False, unit="currencyUSD", stacking="normal",
         overrides=channel_overrides(), legend=True, show_value="never",
         description="Stacked bars: total height = all channels; each segment = one channel's share."),
    table("Category x channel: revenue, margin, discount and returns",
          f"SELECT disease_category AS category, {pivot_channels('net_sales_usd')}, SUM(net_sales_usd) AS \"total net sales\", "
          f"SUM(gross_margin_usd) AS \"gross margin\", ROUND(100 * SUM(discount_usd) / NULLIF(SUM(gross_sales_usd), 0), 2) AS \"discount %\", "
          f"ROUND(100.0 * SUM(units_returned) / NULLIF(SUM(units_sold), 0), 2) AS \"return %\" "
          f"FROM dwh.mv_sales_monthly WHERE {TF} AND {CAT} GROUP BY 1 ORDER BY \"total net sales\" DESC",
          0, 27, 24, 8, sort="total net sales",
          defaults={"unit": "currencyUSD", "decimals": 0},
          overrides=[by_name("category", [{"id": "custom.width", "value": 300}]),
                     gauge_cell("total net sales", MAG, "currencyUSD"),
                     by_name("discount %", [{"id": "unit", "value": "percent"}, {"id": "decimals", "value": 2}]),
                     by_name("return %", [{"id": "unit", "value": "percent"}, {"id": "decimals", "value": 2}])]
          + [by_name(n, [{"id": "custom.cellOptions", "value": {"type": "color-text"}}, {"id": "color", "value": fixed(c)}])
             for n, c in CHANNEL_COLORS]),
]
channel = dashboard("sdi-channel", "SDI 2 - Channel revenue & margin",
                    "Which channels and categories drive revenue and gross margin?",
                    channel_panels, [V_CATEGORY])

# ============================================================== 3. Hospital forecast vs actual & unfulfilled demand
_pid[0] = 0
HD = f"FROM dwh.mv_hospital_demand_monthly WHERE {TF} AND {HSP} AND {CAT}"
hosp_link = [{"title": "Filter this dashboard to ${__data.fields.hospital}",
              "url": "/d/sdi-hospital?var-hospital=${__data.fields.hospital}&${category:queryparam}&${__url_time_range}"}]
COVER = ("WITH m AS (SELECT hospital_name, generic_name, disease_category, month_start, closing_stock_packs, "
         "unfulfilled_packs, AVG(consumed_packs) OVER (PARTITION BY hospital_id, medicine_id ORDER BY month_start "
         "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS avg_use, SUM(unfulfilled_packs) OVER (PARTITION BY hospital_id, "
         "medicine_id ORDER BY month_start ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS unf3 "
         f"FROM dwh.mv_hospital_demand_monthly WHERE {HSP} AND {CAT}) "
         "SELECT *, ROUND(closing_stock_packs / NULLIF(avg_use, 0), 2) AS cover FROM m "
         "WHERE month_start = (SELECT MAX(month_start) FROM dwh.mv_hospital_demand_monthly)")
COVER_STEPS = [(None, CRIT), (0.5, WARN), (1, GOOD)]
hospital_panels = freshness() + [
    stat("Fill rate - latest quarter", f"SELECT ROUND(100.0 * (1 - SUM(unfulfilled_packs)::numeric / NULLIF(SUM(requested_packs), 0)), 2) AS \"fill rate\" {HOSP_LATEST}",
         0, 3, 5, 5, unit="percent", decimals=2, steps=[(None, CRIT), (98, WARN), (99.5, GOOD)],
         description="1 - unfulfilled / requested packs. Target >= 99.5 %."),
    stat("Forecast bias - latest quarter", f"SELECT ROUND(100.0 * (SUM(consumed_packs) - SUM(forecast_packs)) / NULLIF(SUM(forecast_packs), 0), 2) AS bias {HOSP_LATEST}",
         5, 3, 5, 5, unit="percent", decimals=2, steps=[(None, CRIT), (-5, WARN), (-2, GOOD), (2, WARN), (5, CRIT)],
         description="(consumed - forecast) / forecast. Positive = under-forecast."),
    stat("Forecast error (WAPE) - latest quarter", f"SELECT ROUND(100.0 * SUM(abs_forecast_error) / NULLIF(SUM(consumed_packs), 0), 2) AS wape {HOSP_LATEST}",
         10, 3, 5, 5, unit="percent", decimals=2, steps=[(None, GOOD), (10, WARN), (20, CRIT)],
         description="Weighted absolute percentage error = sum|consumed - forecast| / sum consumed."),
    stat("Unfulfilled packs - latest quarter", f"SELECT SUM(unfulfilled_packs) AS packs {HOSP_LATEST}",
         15, 3, 5, 5, unit="locale", decimals=0, steps=[(None, GOOD), (200, WARN), (600, CRIT)]),
    stat("Stockout days - latest quarter", f"SELECT SUM(stockout_days) AS days {HOSP_LATEST}",
         20, 3, 4, 5, unit="locale", decimals=0, steps=[(None, GOOD), (30, WARN), (90, CRIT)],
         description="Sum of hospital x medicine stockout days."),
    stat("Early warning: pairs below 0.5 month of cover",
         f"SELECT COUNT(*) FILTER (WHERE cover < 0.5) AS \"critical (< 0.5 mo)\", COUNT(*) FILTER (WHERE cover >= 0.5 AND cover < 1) "
         f"AS \"watch (0.5-1 mo)\" FROM ({COVER}) x",
         0, 8, 5, 9, unit="locale", decimals=0, show_names=True,
         overrides=[color_override("critical (< 0.5 mo)", CRIT), color_override("watch (0.5-1 mo)", WARN)],
         description="Leading indicator. Months of cover = closing stock / average monthly consumption (last 3 months). "
                     "In 2023-2026 every unfulfilled pack and every stockout day came the month after cover fell "
                     "below 0.5; cover >= 0.5 was never followed by a shortage."),
    table("Early warning: hospital x medicine pairs to replenish now (latest month, cover < 1 month)",
          f"SELECT hospital_name AS hospital, generic_name AS medicine, disease_category AS category, "
          f"closing_stock_packs AS \"closing stock\", ROUND(avg_use, 1) AS \"avg use / month\", cover AS \"months of cover\", "
          f"unf3 AS \"unfulfilled last 3 mo\" FROM ({COVER}) x WHERE cover < 1 ORDER BY cover ASC, avg_use DESC",
          5, 8, 19, 9,
          overrides=[by_name("months of cover", [{"id": "decimals", "value": 2}, {"id": "color", "value": {"mode": "thresholds"}},
                                                 {"id": "thresholds", "value": thresholds(COVER_STEPS)},
                                                 {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}}]),
                     gauge_cell("unfulfilled last 3 mo", SERIOUS, "short")],
          description="Sorted by risk: lowest cover first. Red = below 0.5 month (shortage likely next month), "
                      "amber = 0.5-1 month (watch). Act on red rows before they become unfulfilled demand."),
    panel("Forecast vs actual: bias per month (%)", "timeseries",
          f"SELECT month_start AS time, ROUND(100.0 * (SUM(consumed_packs) - SUM(forecast_packs)) / NULLIF(SUM(forecast_packs), 0), 2) "
          f"AS \"bias %\" {HD} GROUP BY 1 ORDER BY 1",
          0, 17, 14, 9, fmt="time_series",
          options={"legend": {"showLegend": False}, "tooltip": {"mode": "single"}},
          defaults={"unit": "percent", "decimals": 1, "color": fixed(HOSP),
                    "thresholds": thresholds([(None, "transparent"), (2, WARN)]),
                    "custom": {"drawStyle": "bars", "fillOpacity": 85, "lineWidth": 0, "barAlignment": 0,
                               "thresholdsStyle": {"mode": "dashed"}}},
          description="(actual consumption - forecast) / forecast. Above 0 = hospitals used more than forecast "
                      "(under-forecast); dashed amber line = 2 % tolerance. Most months sit above zero and the "
                      "peaks above 2 % fall in Q4/Q1: the forecast is systematically low around the seasonal peak."),
    bars("Unfulfilled packs by hospital (use the Hospital filter to drill in)",
         f"SELECT hospital_name AS hospital, SUM(unfulfilled_packs) AS \"unfulfilled packs\" {HD} GROUP BY 1 ORDER BY 2 DESC",
         14, 17, 10, 9, "hospital", unit="short", color=SERIOUS),
    table("Actual / forecast ratio by hospital and quarter",
          f"SELECT hospital_name AS hospital, TO_CHAR(DATE_TRUNC('quarter', month_start), 'YYYY-\"Q\"Q') AS quarter, "
          f"ROUND(SUM(consumed_packs)::numeric / NULLIF(SUM(forecast_packs), 0), 3) AS ratio {HD} GROUP BY 1, 2 ORDER BY 2, 1",
          0, 26, 24, 9,
          transformations=[{"id": "groupingToMatrix", "options": {"columnField": "quarter", "rowField": "hospital",
                                                                 "valueField": "ratio", "emptyValue": "null"}}],
          defaults={"decimals": 3, "color": {"mode": "thresholds"},
                    "thresholds": thresholds([(None, SERIOUS), (0.98, WARN), (0.99, "transparent"), (1.01, WARN), (1.02, CRIT)]),
                    "custom": {"align": "center", "cellOptions": {"type": "color-background", "mode": "basic"}}},
          overrides=[by_name("hospital\\quarter", [{"id": "custom.cellOptions", "value": {"type": "auto"}},
                                                    {"id": "custom.align", "value": "left"}, {"id": "custom.width", "value": 250}])],
          description="1.000 = perfect forecast. >1 = consumption above forecast (under-forecast, stockout risk); "
                      "<1 = over-forecast (excess stock). Only exceptions are coloured: amber = 1-2 % off, red = more than 2 % under-forecast, orange = more than 2 % over-forecast."),
    bars("Unfulfilled packs by therapeutic category",
         f"SELECT disease_category AS category, SUM(unfulfilled_packs) AS \"unfulfilled packs\" {HD} GROUP BY 1 ORDER BY 2 DESC",
         0, 35, 10, 9, "category", unit="short", color=SERIOUS),
    lines("Drill-across: seasonality of hospital consumption vs hospital-pharmacy sales (index, period avg = 100)",
          f"WITH m AS (SELECT month_start, SUM(consumed_packs) AS c, SUM(pharmacy_units_sold) AS s "
          f"FROM dwh.mv_hospital_sales_vs_demand WHERE {TF} AND hospital_name IN ($hospital) AND disease_category IN ($category) "
          f"GROUP BY 1) SELECT month_start AS time, ROUND(100.0 * c / NULLIF(AVG(c) OVER (), 0), 1) AS \"hospital consumption (demand fact)\", "
          f"ROUND(100.0 * s / NULLIF(AVG(s) OVER (), 0), 1) AS \"hospital-pharmacy sales (sales fact)\" FROM m ORDER BY 1",
          10, 35, 14, 9, unit="short",
          overrides=[color_override("hospital consumption (demand fact)", HOSP),
                     color_override("hospital-pharmacy sales (sales fact)", COLD)],
          description="Both facts are aggregated separately to month x hospital x medicine and joined on conformed "
                      "dimensions (no row multiplication). Each series is indexed to its own average (=100) because "
                      "the volumes differ ~50x: inpatient consumption is stable, pharmacy sales peak every January."),
    table("Follow-up list: months with unfulfilled demand",
          f"SELECT TO_CHAR(month_start, 'YYYY-MM') AS month, hospital_name AS hospital, generic_name AS medicine, "
          f"disease_category AS category, forecast_packs AS forecast, consumed_packs AS consumed, unfulfilled_packs AS unfulfilled, "
          f"stockout_days AS \"stockout days\" {HD} AND unfulfilled_packs > 0 ORDER BY month_start DESC, unfulfilled_packs DESC LIMIT 200",
          0, 44, 24, 9, overrides=[gauge_cell("unfulfilled", SERIOUS, "short")],
          description="Order-level detail for the supply team: which hospital, medicine and month to fix."),
]
hospital = dashboard("sdi-hospital", "SDI 3 - Hospital forecast vs actual & unfulfilled demand",
                     "How accurate are hospital forecasts, and where is demand going unfulfilled?",
                     hospital_panels, [V_HOSPITAL, V_CATEGORY])

# ============================================================== 4. Fast vs slow movers
_pid[0] = 0
MED = "CASE WHEN cold_chain_flag = 'Y' THEN generic_name || ' ❄' ELSE generic_name END"
MS = f"FROM dwh.mv_sales_monthly WHERE {TF} AND {CH} AND {CAT}"
movers_panels = freshness() + [
    bars("Top 10 fast movers (avg packs sold per month)",
         f"SELECT {MED} AS medicine, ROUND(SUM(units_sold)::numeric / COUNT(DISTINCT month_start), 1) AS \"packs / month\" "
         f"{MS} GROUP BY 1 ORDER BY 2 DESC LIMIT 10",
         0, 3, 12, 10, "medicine", unit="short", color=MAG,
         description="Velocity = packs sold / months with sales in the selected period. ❄ = cold-chain medicine."),
    bars("Bottom 10 slow movers (avg packs sold per month)",
         f"SELECT {MED} AS medicine, ROUND(SUM(units_sold)::numeric / COUNT(DISTINCT month_start), 1) AS \"packs / month\" "
         f"{MS} GROUP BY 1 ORDER BY 2 ASC LIMIT 10",
         12, 3, 12, 10, "medicine", unit="short", color=MAG,
         description="Slow movers tie up stock and expire first. ❄ = cold-chain (2-8 °C) medicine."),
    bars("Cold-chain vs ambient: share of units vs share of revenue",
         f"SELECT CASE WHEN cold_chain_flag = 'Y' THEN 'Cold-chain ❄' ELSE 'Ambient' END AS segment, "
         f"ROUND(100.0 * SUM(units_sold) / SUM(SUM(units_sold)) OVER (), 1) AS \"% of units\", "
         f"ROUND(100.0 * SUM(net_sales_usd) / SUM(SUM(net_sales_usd)) OVER (), 1) AS \"% of revenue\" {MS} GROUP BY 1 ORDER BY 1 DESC",
         0, 13, 10, 8, "segment", unit="percent", legend=True,
         overrides=[color_override("% of units", MAG), color_override("% of revenue", COLD)],
         description="Cold-chain items are a tiny share of packs but a large share of revenue: slow but valuable."),
    bars("Velocity by therapeutic category (packs / month)",
         f"SELECT disease_category AS category, ROUND(SUM(units_sold)::numeric / COUNT(DISTINCT month_start), 0) AS \"packs / month\" "
         f"{MS} GROUP BY 1 ORDER BY 2 DESC",
         10, 13, 14, 8, "category", unit="short"),
    table("All medicines: velocity, revenue and share (sortable)",
          f"SELECT generic_name AS medicine, disease_category AS category, therapeutic_class AS class, "
          f"CASE WHEN cold_chain_flag = 'Y' THEN 'Yes ❄' ELSE 'No' END AS \"cold chain\", "
          f"SUM(units_sold) AS \"packs sold\", ROUND(SUM(units_sold)::numeric / COUNT(DISTINCT month_start), 1) AS \"packs / month\", "
          f"SUM(net_sales_usd) AS \"net sales\", ROUND(SUM(net_sales_usd) / NULLIF(SUM(units_sold), 0), 2) AS \"net $ / pack\", "
          f"ROUND(100.0 * SUM(units_sold) / SUM(SUM(units_sold)) OVER (), 2) AS \"% of units\" "
          f"{MS} GROUP BY 1, 2, 3, 4 ORDER BY \"packs / month\" DESC",
          0, 21, 24, 11, sort="packs / month",
          overrides=[gauge_cell("packs / month", MAG, "short"),
                     by_name("net sales", [{"id": "unit", "value": "currencyUSD"}, {"id": "decimals", "value": 0}]),
                     by_name("net $ / pack", [{"id": "unit", "value": "currencyUSD"}]),
                     by_name("% of units", [{"id": "unit", "value": "percent"}])],
          description="Click a column header to re-rank. Fast movers at the top, slow movers at the bottom."),
]
movers = dashboard("sdi-movers", "SDI 4 - Fast vs slow movers",
                   "Which cold-chain and ambient medicines move fastest and slowest, by therapeutic category?",
                   movers_panels, [V_CHANNEL, V_CATEGORY])

DASHBOARDS = [("01_sdi_executive", executive), ("02_sdi_channel", channel),
              ("03_sdi_hospital", hospital), ("04_sdi_movers", movers)]

if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for name, d in DASHBOARDS:
        (OUT / f"{name}.json").write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
        print("wrote", name, len(d["panels"]), "panels")
