view: fct_retail_sales {
  sql_table_name: mart.fct_retail_sales ;;

  dimension: sale_id {
    primary_key: yes
    type: string
    sql: ${TABLE}.sale_id ;;
  }

  dimension_group: event {
    type: time
    timeframes: [raw, time, date, week, month]
    sql: ${TABLE}.event_ts ;;
  }

  dimension: channel {
    type: string
    sql: ${TABLE}.channel ;;
  }

  dimension: region {
    type: string
    sql: ${TABLE}.region ;;
  }

  dimension: category {
    type: string
    sql: ${TABLE}.category ;;
  }

  measure: total_net_revenue {
    type: sum
    sql: ${TABLE}.net_amount ;;
    value_format_name: usd
  }

  measure: total_gross_margin {
    type: sum
    sql: ${TABLE}.gross_margin_amount ;;
    value_format_name: usd
  }

  measure: gross_margin_pct {
    type: number
    sql: (${total_gross_margin} / NULLIF(${total_net_revenue}, 0)) * 100 ;;
    value_format: "0.00\"%\""
  }
}
