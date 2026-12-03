# part_06_card_investment_pipelines.py

import uuid
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, DateType, DecimalType, StringType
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
  spark = SparkSession.builder.appName(
      "Part06_CardInvestmentPipelines"
  ).getOrCreate()

  uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())
  spark.udf.register("uuid", uuid_udf)

  print(
      "--- Part 6: Card Validation & Master, Links, Investment Data Start ---"
  )

  # Table 51: Validated Card Data
  df_parsed = read_table(spark, "qwiklabs_bank.Card_Data_Parsed").alias("p")
  df_acct_master = read_table(spark, "qwiklabs_bank.Account_Master").alias("am")
  df_cust_master = read_table(spark, "qwiklabs_bank.Customer_Master").alias(
      "cm"
  )
  df_card_type_ref = read_table(
      spark, "qwiklabs_bank.Card_Type_Reference"
  ).alias("ct_ref")
  df_card_status_ref = read_table(
      spark, "qwiklabs_bank.Card_Status_Reference"
  ).alias("cs_ref")

  df_validated = (
      df_parsed.join(
          df_acct_master,
          F.col("p.raw_account_id") == F.col("am.primary_raw_account_id"),
          "left",
      )
      .join(
          df_cust_master,
          F.col("p.raw_customer_id") == F.col("cm.primary_raw_customer_id"),
          "left",
      )
      .join(F.broadcast(df_card_type_ref), "card_type_code", "left")
      .join(F.broadcast(df_card_status_ref), "card_status_code", "left")
      .select(
          "p.raw_card_id",
          "p.source_system",
          "p.card_number_token",
          F.col("p.cardholder_name_raw").alias("cardholder_name"),
          "p.raw_account_id",
          "am.account_master_id",
          F.col("am.account_type_name").alias("linked_account_type"),
          "p.raw_customer_id",
          F.col("cm.customer_master_id").alias(
              "primary_cardholder_customer_master_id"
          ),
          F.col("cm.full_name").alias("primary_cardholder_full_name"),
          "p.card_type_code",
          # "ct_ref.*",
          "p.issue_date",
          "p.expiry_date",
          "p.card_verification_value_present",
          "p.card_status_code",
          F.col("cs_ref.status_description").alias("card_status_description"),
          F.col("cs_ref.is_active_status").alias("is_card_active"),
          F.col("cs_ref.is_blocked_status").alias("is_card_blocked"),
          F.col("cs_ref.is_closed_status").alias("is_card_closed"),
          "p.credit_limit",
          "p.cash_limit",
          "p.billing_address_raw_id",
          F.when(F.col("am.account_master_id").isNull(), "Account Not Found")
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated, "qwiklabs_bank.Card_Data_Validated")

  # Table 52: Master Card Table
  df_validated_card = read_table(
      spark, "qwiklabs_bank.Card_Data_Validated"
  ).filter(F.col("validation_status") == "Valid")
  df_latest = get_latest_from_group(
      df_validated_card,
      ["raw_card_id", "card_number_token"],
      "validation_timestamp",
  )
  df_master = (
      df_latest.groupBy("raw_card_id", "card_number_token", "card_type_code")
      .agg(
          F.first("source_system").alias("source_system_origin"),
          F.first(
              F.concat_ws(" ", "card_type_code", "card_status_code")
          ).alias("card_type_name"),
          F.first("issue_date").alias("issue_date"),
          F.first("expiry_date").alias("expiry_date"),
          F.first("card_status_code").alias("card_status_code"),
          F.first("card_status_description").alias("card_status_description"),
          F.first("is_card_active").alias("is_card_active"),
          F.first("credit_limit").alias("credit_limit"),
          F.first("cash_limit").alias("cash_limit"),
          F.min(df_validated_card["validation_timestamp"]).alias(
              "created_timestamp"
          ),
          F.max(df_validated_card["validation_timestamp"]).alias(
              "last_updated_timestamp"
          ),
      )
      .withColumn("card_master_id", uuid_udf())
      .select(
          "card_master_id",
          F.col("raw_card_id").alias("primary_raw_card_id"),
          "source_system_origin",
          "card_number_token",
          "card_type_code",
          "card_type_name",
          "issue_date",
          "expiry_date",
          "card_status_code",
          "card_status_description",
          "is_card_active",
          "credit_limit",
          "cash_limit",
          "created_timestamp",
          "last_updated_timestamp",
      )
  )
  save_table(df_master, "qwiklabs_bank.Card_Master")

  # Table 53: Card Account Link
  df_card_master = read_table(spark, "qwiklabs_bank.Card_Master").alias("cm")
  df_link_acct = (
      df_validated_card.join(
          df_card_master,
          F.col("raw_card_id") == F.col("cm.primary_raw_card_id"),
          "inner",
      )
      .select(
          F.col("cm.card_master_id"),
          F.col("account_master_id"),
          F.lit("PRIMARY").alias("link_type"),
          F.col("validation_timestamp").alias("link_established_timestamp"),
      )
      .distinct()
  )
  save_table(df_link_acct, "qwiklabs_bank.Card_Account_Link")

  # Table 54: Card Customer Link
  df_link_cust = (
      df_validated_card.join(
          df_card_master,
          F.col("raw_card_id") == F.col("cm.primary_raw_card_id"),
          "inner",
      )
      .select(
          F.col("cm.card_master_id"),
          F.col("primary_cardholder_customer_master_id").alias(
              "customer_master_id"
          ),
          F.lit("PRIMARY_CARDHOLDER").alias("role"),
          F.col("validation_timestamp").alias("link_established_timestamp"),
      )
      .distinct()
  )
  save_table(df_link_cust, "qwiklabs_bank.Card_Customer_Link")

  # Table 55: Investment Product Reference
  df = spark.createDataFrame(
      [
          (
              "PROD001",
              "US0378331005",
              "037833100",
              None,
              "AAPL",
              "Apple Inc.",
              "Stock",
              "Equity",
              "US Large Cap Equity",
              "Apple Inc.",
              "NASDAQ",
              "USD",
          ),
          (
              "PROD002",
              "IE00B3RBWM25",
              None,
              "B3RBWM2",
              "VUSA",
              "Vanguard S&P 500 UCITS ETF",
              "ETF",
              "Equity",
              "US Large Cap Equity",
              "Vanguard",
              "LSE",
              "GBP",
          ),
      ],
      [
          "investment_product_code",
          "isin_code",
          "cusip_code",
          "sedol_code",
          "ticker_symbol",
          "product_name",
          "product_type",
          "asset_class",
          "sub_asset_class",
          "issuer_name",
          "exchange_name",
          "currency_code",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Investment_Product_Reference",
  )

  # Table 56: Investment Holding Status Reference
  df = spark.createDataFrame(
      [
          ("ACTIVE", "Currently held asset", "true"),
          ("SOLD", "Asset has been sold", "false"),
      ],
      ["holding_status_code", "status_description", "is_currently_held"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()).withColumn(
          "is_currently_held", F.col("is_currently_held").cast("boolean")
      ),
      "qwiklabs_bank.Investment_Holding_Status_Reference",
  )

  # Table 57: Raw Investment Holding Data
  df = spark.createDataFrame(
      [(
          "HOLD001",
          "BrokeragePlatform",
          "PORT001",
          "INVACC001",
          "CUST001",
          "AAPL",
          "TICKER",
          "50",
          "2022-01-10",
          "170.00",
          "8500.00",
          "175.00",
          "8750.00",
          "2025-07-17 16:00:00",
          "USD",
          "DTC",
          "ACTIVE",
      )],
      [
          "raw_holding_id",
          "source_system",
          "raw_portfolio_id",
          "raw_account_id",
          "raw_customer_id",
          "product_identifier_raw",
          "product_identifier_type_raw",
          "quantity_text",
          "acquisition_date_text",
          "acquisition_price_text",
          "acquisition_cost_text",
          "market_price_text",
          "market_value_text",
          "valuation_date_text",
          "currency_raw",
          "location_raw",
          "status_raw",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Investment_Holding_Raw",
  )

  # Table 58: Parsed Investment Holding Data
  df_raw = read_table(spark, "qwiklabs_bank.Investment_Holding_Raw")
  df_parsed = df_raw.select(
      "raw_holding_id",
      "source_system",
      "raw_portfolio_id",
      "raw_account_id",
      "raw_customer_id",
      "product_identifier_raw",
      F.upper("product_identifier_type_raw").alias("product_identifier_type"),
      F.col("quantity_text").cast(DecimalType(18, 4)).alias("quantity"),
      F.to_date("acquisition_date_text").alias("acquisition_date"),
      F.col("acquisition_price_text")
      .cast(DecimalType(18, 2))
      .alias("acquisition_price"),
      F.col("acquisition_cost_text")
      .cast(DecimalType(18, 2))
      .alias("acquisition_cost"),
      F.col("market_price_text").cast(DecimalType(18, 2)).alias("market_price"),
      F.col("market_value_text").cast(DecimalType(18, 2)).alias("market_value"),
      F.to_timestamp("valuation_date_text").alias("valuation_timestamp"),
      F.upper("currency_raw").alias("currency_code"),
      F.col("location_raw").alias("holding_location"),
      F.upper("status_raw").alias("holding_status_code"),
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Investment_Holding_Parsed")

  spark.stop()


if __name__ == "__main__":
  main()