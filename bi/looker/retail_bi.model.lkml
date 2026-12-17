connection: "retail_bi_warehouse"

include: "/views/*.view.lkml"

explore: fct_retail_sales {
  label: "Omnichannel Retail Sales"
  join: dim_products {
    type: left_outer
    sql_on: ${fct_retail_sales.sku} = ${dim_products.sku} ;;
    relationship: many_to_one
  }
  join: dim_customers {
    type: left_outer
    sql_on: ${fct_retail_sales.customer_id} = ${dim_customers.customer_id} ;;
    relationship: many_to_one
  }
}
