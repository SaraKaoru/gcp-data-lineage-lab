# part_07_investment_and_snapshot.py

import uuid

from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType
from pyspark.sql.types import StructField
from pyspark.sql.types import StructType
from pyspark.sql.window import Window


# --- Helper Functions ---
def save_table(df, table_name):
  print(f"Saving table: {table_name}")
  df.write.format("bigquery").mode("overwrite").option(
      "writeMethod", "direct"
  ).option("table", table_name).save(table_name)


def read_table(spark, table_name):
  return spark.read.format("bigquery").option("table", table_name).load()


def get_latest_from_group(df, partition_keys, order_key, is_asc=False):
  """Uses a window function to get the most recent record from each group."""
  order_col = F.col(order_key).asc() if is_asc else F.col(order_key).desc()
  window = Window.partitionBy(*partition_keys).orderBy(order_col)
  return (
      df.withColumn("row_num", F.row_number().over(window))
      .filter(F.col("row_num") == 1)
      .drop("row_num")
  )


def main():
  """Main function to run the data processing pipeline based on the provided SQL logic.

  This script handles: 1.  Validation and mastering of investment and portfolio
  data. 2.  Creation of marketing-related reference tables. 3.  Creation of a
  detailed, analytical customer profile snapshot.
  """
  spark = SparkSession.builder.appName(
      "Part07_InvestmentAndSnapshot_FromSQL"
  ).getOrCreate()

  uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())
  spark.udf.register("GENERATE_UUID", uuid_udf)

  print(
      "--- Part 7: Replicating SQL logic for Investment, Marketing, and"
      " Snapshot ---"
  )

  # Table 59: Validated Investment Holding Data
  print("Processing Table 59: Investment_Holding_Validated")
  df_parsed = read_table(
      spark, "qwiklabs_bank.Investment_Holding_Parsed"
  ).alias("p")
  df_prod_ref = read_table(
      spark, "qwiklabs_bank.Investment_Product_Reference"
  ).alias("ip_ref")
  df_ihs_ref = read_table(
      spark, "qwiklabs_bank.Investment_Holding_Status_Reference"
  ).alias("ihs_ref")
  df_cur_ref = read_table(spark, "qwiklabs_bank.Currency_Reference").alias(
      "cur_ref"
  )
  df_am = read_table(spark, "qwiklabs_bank.Account_Master").alias("am")
  df_cm = read_table(spark, "qwiklabs_bank.Customer_Master").alias("cm")

  # Unpivot product reference to allow a single join
  prod_ref_unioned = (
      df_prod_ref.select(
          "investment_product_code",
          "product_name",
          "product_type",
          "asset_class",
          F.col("isin_code").alias("product_identifier_raw"),
          F.lit("ISIN").alias("product_identifier_type"),
      )
      .unionByName(
          df_prod_ref.select(
              "investment_product_code",
              "product_name",
              "product_type",
              "asset_class",
              F.col("cusip_code").alias("product_identifier_raw"),
              F.lit("CUSIP").alias("product_identifier_type"),
          )
      )
      .unionByName(
          df_prod_ref.select(
              "investment_product_code",
              "product_name",
              "product_type",
              "asset_class",
              F.col("ticker_symbol").alias("product_identifier_raw"),
              F.lit("TICKER").alias("product_identifier_type"),
          )
      )
      .filter(F.col("product_identifier_raw").isNotNull())
      .distinct()
  )

  df_validated = (
      df_parsed.join(
          prod_ref_unioned,
          ["product_identifier_raw", "product_identifier_type"],
          "left",
      )
      .join(df_ihs_ref, "holding_status_code", "left")
      .join(df_cur_ref, "currency_code", "left")
      .join(
          df_am,
          F.col("p.raw_account_id") == F.col("am.primary_raw_account_id"),
          "left",
      )
      .join(
          df_cm,
          F.col("p.raw_customer_id") == F.col("cm.primary_raw_customer_id"),
          "left",
      )
      .withColumn(
          "validation_status",
          F.when(
              F.col("am.account_master_id").isNull(),
              "Linked Account Master ID Not Found",
          )
          .when(
              F.col("cm.customer_master_id").isNull(),
              "Linked Customer Master ID Not Found",
          )
          .when(
              F.col("ip_ref.investment_product_code").isNull(),
              "Investment Product Not Found in Reference",
          )
          .when(
              F.col("cur_ref.currency_code").isNull(), "Invalid Currency Code"
          )
          .when(
              F.col("ihs_ref.holding_status_code").isNull(),
              "Invalid Holding Status Code",
          )
          .when(
              F.col("p.quantity").isNull() | (F.col("p.quantity") < 0),
              "Invalid Quantity",
          )
          .when(
              F.col("p.acquisition_date").isNull(), "Invalid Acquisition Date"
          )
          .otherwise("Valid"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
      .select(
          "p.raw_holding_id",
          "p.source_system",
          "p.raw_portfolio_id",
          "p.raw_account_id",
          "am.account_master_id",
          F.col("am.account_type_name").alias("linked_account_type"),
          "p.raw_customer_id",
          "cm.customer_master_id",
          F.col("cm.full_name").alias("customer_full_name"),
          "p.product_identifier_raw",
          "p.product_identifier_type",
          "investment_product_code",
          F.col("product_name").alias("investment_product_name"),
          F.col("product_type").alias("investment_product_type"),
          F.col("asset_class").alias("investment_asset_class"),
          "p.quantity",
          "p.acquisition_date",
          "p.acquisition_price",
          "p.acquisition_cost",
          "p.market_price",
          "p.market_value",
          "p.valuation_timestamp",
          "p.currency_code",
          "cur_ref.currency_name",
          "p.holding_location",
          "p.holding_status_code",
          F.col("ihs_ref.status_description").alias(
              "holding_status_description"
          ),
          "ihs_ref.is_currently_held",
          "p.raw_ingestion_timestamp",
          "p.parsing_timestamp",
          "validation_status",
          "validation_timestamp",
      )
  )
  save_table(df_validated, "qwiklabs_bank.Investment_Holding_Validated")

  # Table 60: Raw Portfolio Data Ingestion (Creating sample data)
  print("Processing Table 60: Portfolio_Data_Raw")
  portfolio_schema = StructType([
      StructField("raw_portfolio_id", StringType(), False),
      StructField("source_system", StringType(), True),
      StructField("portfolio_name", StringType(), True),
      StructField("portfolio_type_raw", StringType(), True),
      StructField("raw_customer_ids", StringType(), True),
      StructField("raw_account_ids", StringType(), True),
      StructField("creation_date_text", StringType(), True),
      StructField("status_raw", StringType(), True),
      StructField("risk_profile_raw", StringType(), True),
      StructField("investment_objective_raw", StringType(), True),
  ])
  portfolio_data = [(
      "PORT001",
      "WealthMgmt",
      "John Doe Retirement",
      "Retirement",
      "CUST001",
      "INVACC001",
      "2023-01-15",
      "Active",
      "Moderate",
      "Long-term Growth",
  )]
  df_raw_portfolio = spark.createDataFrame(
      data=portfolio_data, schema=portfolio_schema
  )

  save_table(
      df_raw_portfolio.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Portfolio_Data_Raw",
  )

  # Table 61: Parsed Portfolio Data
  print("Processing Table 61: Portfolio_Data_Parsed")
  df_parsed_portfolio = (
      read_table(spark, "qwiklabs_bank.Portfolio_Data_Raw")
      .select(
          "raw_portfolio_id",
          "source_system",
          "portfolio_name",
          F.trim("portfolio_type_raw").alias("portfolio_type"),
          F.split("raw_customer_ids", ",").alias("raw_customer_id_array"),
          F.split("raw_account_ids", ",").alias("raw_account_id_array"),
          F.to_date("creation_date_text", "yyyy-MM-dd").alias("creation_date"),
          F.upper("status_raw").alias("portfolio_status"),
          F.trim("risk_profile_raw").alias("risk_profile"),
          F.trim("investment_objective_raw").alias("investment_objective"),
          F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
      )
      .withColumn("parsing_timestamp", F.current_timestamp())
  )
  save_table(df_parsed_portfolio, "qwiklabs_bank.Portfolio_Data_Parsed")

  # Table 62: Master Portfolio Table
  print("Processing Table 62: Portfolio_Master")
  df_parsed_p = read_table(spark, "qwiklabs_bank.Portfolio_Data_Parsed")
  window_spec = Window.partitionBy("raw_portfolio_id").orderBy(
      F.col("parsing_timestamp").desc()
  )
  df_latest_p = df_parsed_p.withColumn(
      "row_num", F.row_number().over(window_spec)
  ).filter(F.col("row_num") == 1)

  df_master_p = (
      df_parsed_p.groupBy("raw_portfolio_id")
      .agg(
          F.min("source_system").alias("source_system_origin"),
          F.min("portfolio_name").alias("portfolio_name"),
          F.min("portfolio_type").alias("portfolio_type"),
          F.min("creation_date").alias("creation_date"),
          F.first(df_latest_p["portfolio_status"]).alias("portfolio_status"),
          F.first(df_latest_p["risk_profile"]).alias("risk_profile"),
          F.first(df_latest_p["investment_objective"]).alias(
              "investment_objective"
          ),
          F.min("parsing_timestamp").alias("created_timestamp"),
          F.max("parsing_timestamp").alias("last_updated_timestamp"),
      )
      .withColumn("portfolio_master_id", F.expr("GENERATE_UUID()"))
      .select(
          "portfolio_master_id",
          F.col("raw_portfolio_id").alias("primary_raw_portfolio_id"),
          "source_system_origin",
          "portfolio_name",
          "portfolio_type",
          "creation_date",
          "portfolio_status",
          "risk_profile",
          "investment_objective",
          "created_timestamp",
          "last_updated_timestamp"
      )
  )
  save_table(df_master_p, "qwiklabs_bank.Portfolio_Master")

  # Table 63: Master Investment Holding Table
  print("Processing Table 63: Investment_Holding_Master")
  df_validated_holdings = read_table(
      spark, "qwiklabs_bank.Investment_Holding_Validated"
  ).alias("v")
  df_portfolio_master = read_table(
      spark, "qwiklabs_bank.Portfolio_Master"
  ).alias("pm")

  df_holdings_joined = df_validated_holdings.filter(
      F.col("validation_status") == "Valid"
  ).join(
      df_portfolio_master,
      F.col("v.raw_portfolio_id") == F.col("pm.primary_raw_portfolio_id"),
      "left",
  )

  holding_window = Window.partitionBy("v.raw_holding_id").orderBy(
      F.col("v.validation_timestamp").desc()
  )
  df_latest_holding_state = df_holdings_joined.withColumn(
      "rn", F.row_number().over(holding_window)
  ).filter(F.col("rn") == 1)

  df_master_holding = (
      df_holdings_joined.groupBy(
          "v.raw_holding_id",
          "v.account_master_id",
          "v.customer_master_id",
          "pm.portfolio_master_id",
          "v.investment_product_code",
      )
      .agg(
          F.min("v.source_system").alias("source_system_origin"),
          F.min("v.investment_product_name").alias("investment_product_name"),
          F.first(df_latest_holding_state["quantity"]).alias("quantity"),
          F.min("v.acquisition_date").alias("acquisition_date"),
          F.min("v.acquisition_price").alias("acquisition_price"),
          F.min("v.acquisition_cost").alias("acquisition_cost"),
          F.first(df_latest_holding_state["holding_status_code"]).alias(
              "holding_status_code"
          ),
          F.first(df_latest_holding_state["holding_status_description"]).alias(
              "holding_status_description"
          ),
          F.first(df_latest_holding_state["is_currently_held"]).alias(
              "is_currently_held"
          ),
          F.min("v.validation_timestamp").alias("created_timestamp"),
          F.max("v.validation_timestamp").alias("last_updated_timestamp"),
      )
      .withColumn("holding_master_id", F.expr("GENERATE_UUID()"))
      .select(
          "holding_master_id",
          F.col("raw_holding_id").alias("primary_raw_holding_id"),
          "source_system_origin",
          "account_master_id",
          "customer_master_id",
          "portfolio_master_id",
          "investment_product_code",
          "investment_product_name",
          "quantity",
          "acquisition_date",
          "acquisition_price",
          "acquisition_cost",
          "holding_status_code",
          "holding_status_description",
          "is_currently_held",
          "created_timestamp",
          "last_updated_timestamp"
      )
  )
  save_table(df_master_holding, "qwiklabs_bank.Investment_Holding_Master")

  # Tables 64, 65, 66: Marketing Reference Tables
  print("Processing Table 64: Marketing_Channel_Reference")
  df_channel_ref = spark.createDataFrame(
      [
          ("EMAIL", "Email Marketing", "Digital"),
          ("SMS", "SMS Notification", "Digital"),
          ("BRANCH_PROMO", "In-Branch Promotion", "Physical"),
      ],
      ["channel_code", "channel_name", "channel_category"],
  )
  save_table(
      df_channel_ref.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Marketing_Channel_Reference",
  )

  print("Processing Table 65: Customer_Segment_Reference")
  df_segment_ref = spark.createDataFrame(
      [
          ("HNV", "High Net Worth", "Investable Assets > $1M", "Value-based"),
          (
              "MASS_AFF",
              "Mass Affluent",
              "Household Income $100k-$250k",
              "Value-based",
          ),
      ],
      ["segment_code", "segment_name", "segment_description", "segment_type"],
  )
  save_table(
      df_segment_ref.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Customer_Segment_Reference",
  )

  print("Processing Table 66: Marketing_Campaign_Reference")
  df_campaign_ref = (
      spark.createDataFrame(
          [(
              "CAMP01",
              "Q1 2025 Mortgage Refinance Offer",
              "Lead Generation",
              "MTG_FIX",
              "MASS_AFF",
              "2025-01-01",
              "2025-03-31",
              50000.00,
          )],
          [
              "campaign_code",
              "campaign_name",
              "campaign_objective",
              "product_focus_code",
              "target_segment_code",
              "start_date",
              "end_date",
              "budget",
          ],
      )
      .withColumn("start_date", F.to_date("start_date"))
      .withColumn("end_date", F.to_date("end_date"))
  )
  save_table(
      df_campaign_ref.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Marketing_Campaign_Reference",
  )

  # Table 67: Raw Campaign Response Data (sample)
  print("Processing Table 67: Campaign_Response_Raw")
  df_response_raw = spark.createDataFrame(
      [(
          "RESP0001",
          "CRM",
          "CAMP01",
          "CUST001",
          "Email Open",
          "2025-01-20T09:00:00Z",
          "EMAIL",
          "OFFER01",
          "",
      )],
      [
          "raw_response_id",
          "source_system",
          "raw_campaign_code",
          "raw_customer_id",
          "response_type_raw",
          "response_timestamp_text",
          "channel_raw",
          "offer_code_raw",
          "response_value_text",
      ],
  )
  save_table(
      df_response_raw.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Campaign_Response_Raw",
  )

  # Table 68: Customer_Profile_Snapshot
  print("Processing Table 68: Customer_Profile_Snapshot")
  # CTE 1: CurrentAccountBalances
  df_txn_enriched = read_table(
      spark, "qwiklabs_bank.Transaction_Data_Enriched"
  ).alias("t")
  df_txn_type_ref = read_table(
      spark, "qwiklabs_bank.Transaction_Type_Reference"
  ).alias("tt_ref")
  df_balances = (
      df_txn_enriched.join(df_txn_type_ref, "transaction_type_code", "left")
      .filter(
          (F.col("t.transaction_validation_status") == "Valid")
          & (F.col("t.posting_date").isNotNull())
      )
      .withColumn(
          "calculated_amount",
          F.when(
              F.col("tt_ref.financial_impact") == "Debit",
              -F.col("t.transaction_amount"),
          )
          .when(
              F.col("tt_ref.financial_impact") == "Credit",
              F.col("t.transaction_amount"),
          )
          .otherwise(0),
      )
      .groupBy("t.account_master_id")
      .agg(
          F.sum("calculated_amount").alias("calculated_balance"),
          F.max("t.currency_code").alias("currency_code"),
      )
  )

  # CTE 2: CustomerAccountSummary
  df_cust_acct_link = read_table(
      spark, "qwiklabs_bank.Customer_Account_Link"
  ).alias("cal")
  df_acct_master = read_table(spark, "qwiklabs_bank.Account_Master").alias("am")
  df_cust_summary = (
      df_cust_acct_link.join(df_acct_master, "account_master_id")
      .join(df_balances, "account_master_id")
      .filter(
          F.col("am.account_status_code").isin(
              ["OPEN", "ACTIVE_GOOD", "DORMANT"]
          )
      )
      .withColumn(
          "balance_usd",
          F.when(F.col("am.currency_code") == "USD", F.col("calculated_balance"))
          .when(
              F.col("am.currency_code") == "EUR", F.col("calculated_balance") * 1.1
          )
          .when(
              F.col("am.currency_code") == "GBP", F.col("calculated_balance") * 1.3
          )
          .otherwise(0),
      )
      .groupBy("cal.customer_master_id")
      .agg(
          F.countDistinct("cal.account_master_id").alias(
              "total_accounts_count"
          ),
          F.sum("balance_usd").alias("total_balance_usd_equivalent"),
      )
  )

  # CTE 3: Primary Address Link
  df_cust_addr_link = read_table(
      spark, "qwiklabs_bank.Customer_Address_Link"
  ).alias("cal")
  addr_window = Window.partitionBy("cal.customer_master_id").orderBy(
      F.col("cal.valid_from_date").desc(),
      F.col("cal.link_established_timestamp").desc(),
  )
  df_primary_addr_link = (
      df_cust_addr_link.filter(
          (F.col("cal.address_type_id") == "HOME")
          & (F.col("cal.is_primary") == True)
          & (
              (F.col("cal.valid_to_date").isNull())
              | (F.col("cal.valid_to_date") >= F.current_date())
          )
      )
      .withColumn("rn", F.row_number().over(addr_window))
      .filter(F.col("rn") == 1)
  )

  # Final Join
  df_cm_final = read_table(spark, "qwiklabs_bank.Customer_Master").alias("cm")
  df_cs_ref = read_table(
      spark, "qwiklabs_bank.Customer_Status_Reference"
  ).alias("cs_ref")
  df_addr_master = read_table(spark, "qwiklabs_bank.Address_Master").alias(
      "addr"
  )

  df_snapshot = (
      df_cm_final.join(
          df_cs_ref,
          F.col("cm.status_code") == F.col("cs_ref.status_code"),
          "left",
      )
      .join(df_cust_summary, "customer_master_id", "left")
      .join(df_primary_addr_link, "customer_master_id", "left")
      .join(
          df_addr_master,
          F.col("cal.address_master_id") == F.col("addr.address_master_id"),
          "left",
      )
      .select(
          "cm.customer_master_id",
          "cm.full_name",
          "cm.first_name",
          "cm.last_name",
          "cm.date_of_birth",
          F.floor(
              F.months_between(F.current_date(), F.col("cm.date_of_birth")) / 12
          ).alias("age_years"),
          "cm.gender",
          F.col("cm.primary_email").alias("primary_email"),
          F.col("cm.primary_phone").alias("primary_phone"),
          F.col("cm.status_code").alias("customer_status_code"),
          F.col("cs_ref.status_description").alias(
              "customer_status_description"
          ),
          F.col("cm.created_timestamp").alias("customer_created_timestamp"),
          F.col("addr.street_address_line1").alias("primary_address_line1"),
          F.col("addr.street_address_line2").alias("primary_address_line2"),
          F.col("addr.city_name").alias("primary_city"),
          F.col("addr.state_or_province_name").alias("primary_state_province"),
          F.col("addr.postal_code_text").alias("primary_postal_code"),
          F.col("addr.country_code_alpha2").alias("primary_country_code"),
          F.round(
              F.coalesce(F.col("total_balance_usd_equivalent"), F.lit(0)), 2
          ).alias("total_balance_usd_equivalent"),
          F.coalesce(F.col("total_accounts_count"), F.lit(0))
          .cast("int")
          .alias("total_accounts_count"),
      )
      .withColumn("snapshot_timestamp", F.current_timestamp())
  )
  save_table(df_snapshot, "qwiklabs_bank.Customer_Profile_Snapshot")

  print("--- Pipeline Finished Successfully ---")


if __name__ == "__main__":
  main()