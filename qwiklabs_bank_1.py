from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType


def save_table(df, table_name):
  print(f"Saving table: {table_name}")
  df.write.format("bigquery").mode("overwrite").option(
      "writeMethod", "direct"
  ).option("table", table_name).save(table_name)


def main():
  spark = SparkSession.builder.appName("Part01_FoundationalSetup").getOrCreate()

  spark.sql("CREATE DATABASE IF NOT EXISTS qwiklabs_bank")

  print("--- Part 1: Foundational Tables ---")

  # Table 1: Currency_Reference
  df = spark.createDataFrame(
      [
          ("USD", "United States Dollar", 840, 2),
          ("EUR", "Euro", 978, 2),
          ("PLN", "Polish Zloty", 985, 2),
          ("GBP", "Pound Sterling", 826, 2),
      ],
      ["currency_code", "currency_name", "numeric_code", "minor_unit"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Currency_Reference",
  )

  # Table 2: Country_Reference
  df = spark.createDataFrame(
      [
          ("US", "USA", "United States", "Americas", "North America"),
          ("DE", "DEU", "Germany", "Europe", "Western Europe"),
          ("PL", "POL", "Poland", "Europe", "Eastern Europe"),
          ("GB", "GBR", "United Kingdom", "Europe", "Northern Europe"),
      ],
      [
          "country_code_alpha2",
          "country_code_alpha3",
          "country_name",
          "region",
          "sub_region",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Country_Reference",
  )

  # Table 3: Address_Type_Reference
  df = spark.createDataFrame(
      [
          ("HOME", "Residential Address", True),
          ("WORK", "Business Address", True),
          ("MAILING", "Postal Mailing Address", False),
      ],
      ["address_type_id", "address_type_description", "is_physical"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Address_Type_Reference",
  )

  # Table 4: Customer_Status_Reference
  df = spark.createDataFrame(
      [
          ("ACTIVE", "Active customer", True),
          ("INACTIVE", "Inactive customer", False),
          ("PROSPECT", "Prospective Customer", False),
          ("CLOSED", "Relationship Closed", False),
      ],
      ["status_code", "status_description", "is_active_status"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Customer_Status_Reference",
  )

  # Table 5: Account_Type_Reference
  df = spark.createDataFrame(
      [
          ("CHK", "Checking Account", "Deposits", False),
          ("SAV", "Savings Account", "Deposits", True),
          ("C_CARD", "Credit Card", "Credit", False),
          ("LOAN_PERS", "Personal Loan", "Loans", False),
          ("LOAN_MTG", "Mortgage Loan", "Loans", False),
      ],
      [
          "account_type_code",
          "account_type_name",
          "product_category",
          "interest_bearing",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Account_Type_Reference",
  )

  # Table 6: Transaction_Type_Reference
  df = spark.createDataFrame(
      [
          ("DEBIT", "Debit Card Purchase", "Debit", "Purchase"),
          ("CREDIT", "Direct Deposit", "Credit", "Deposit"),
          ("FEE", "Monthly Service Fee", "Debit", "Fee"),
          ("XFER_IN", "Internal Transfer In", "Credit", "Transfer"),
          ("INT_PAY", "Interest Payment", "Credit", "Interest"),
      ],
      [
          "transaction_type_code",
          "transaction_type_description",
          "financial_impact",
          "category",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Transaction_Type_Reference",
  )

  # Table 7: Branch_Details
  df = spark.createDataFrame(
      [
          (
              "B001",
              "Downtown Main Branch",
              "101",
              "Central",
              "2010-01-15",
              True,
              True,
          ),
          (
              "B002",
              "Westside Financial Center",
              "102",
              "West",
              "2015-06-20",
              True,
              False,
          ),
      ],
      [
          "branch_id",
          "branch_name",
          "branch_code",
          "region",
          "opening_date",
          "has_atm",
          "has_drive_thru",
      ],
  )
  save_table(
      df.withColumn(
          "opening_date", F.to_date(F.col("opening_date"))
      ).withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Branch_Details",
  )

  # Table 8: Customer_Data_Raw
  df = spark.createDataFrame(
      [
          (
              "CUST001",
              "CRM",
              "John",
              "Doe",
              "1990-05-15",
              "john.doe@email.com",
              "555-0101",
              "123 Main St",
              None,
              "Anytown",
              "CA",
              "90210",
              "US",
              "ACTIVE",
              "B01",
          ),
          (
              "CUST002",
              "OnlineApp",
              "Jane",
              "Smith",
              "1985-08-22",
              "jane.smith@email.com",
              "555-0102",
              "456 Oak Ave",
              "Apt 2B",
              "Someplace",
              "NY",
              "10001",
              "US",
              "ACTIVE",
              "B01",
          ),
      ],
      [
          "raw_customer_id",
          "source_system",
          "first_name",
          "last_name",
          "date_of_birth_text",
          "email_address",
          "phone_number",
          "raw_address_line1",
          "raw_address_line2",
          "raw_city",
          "raw_state_province",
          "raw_postal_code",
          "raw_country_code",
          "initial_status_code",
          "processing_batch_id",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Customer_Data_Raw",
  )

  # Table 9: Address_Data_Raw
  df = spark.createDataFrame(
      [
          (
              "ADDR01",
              "CRM",
              "CUST001",
              "HOME",
              "123 Main St",
              None,
              "Anytown",
              "CA",
              "90210",
              "US",
              "Y",
              None,
              "2015-01-01",
          ),
          (
              "ADDR02",
              "CRM",
              "CUST002",
              "HOME",
              "456 Oak Ave",
              "Apt 2B",
              "Someplace",
              "NY",
              "10001",
              "US",
              "TRUE",
              "2018-03-10",
              None,
          ),
      ],
      [
          "raw_address_id",
          "source_system",
          "raw_customer_id",
          "raw_address_type",
          "street_address_line1",
          "street_address_line2",
          "city_name",
          "state_or_province_name",
          "postal_code_text",
          "country_code_text",
          "is_primary_address_flag_text",
          "valid_from_date_text",
          "valid_to_date_text",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Address_Data_Raw",
  )

  # Table 10: Customer_Data_Parsed
  df_raw = (
      spark.read.format("bigquery")
      .option("table", "qwiklabs_bank.Customer_Data_Raw")
      .load()
  )
  df_parsed = df_raw.select(
      F.col("raw_customer_id"),
      F.col("source_system"),
      F.col("first_name"),
      F.col("last_name"),
      F.to_date(F.col("date_of_birth_text"), "yyyy-MM-dd").alias(
          "date_of_birth"
      ),
      F.col("email_address"),
      F.col("phone_number"),
      F.col("raw_address_line1"),
      F.col("raw_address_line2"),
      F.col("raw_city"),
      F.col("raw_state_province"),
      F.col("raw_postal_code"),
      F.upper(F.col("raw_country_code")).alias("country_code_alpha2"),
      F.upper(F.col("initial_status_code")).alias("status_code"),
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
      F.col("processing_batch_id"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Customer_Data_Parsed")

  # Table 11: Address_Data_Parsed
  df_raw = (
      spark.read.format("bigquery")
      .option("table", "qwiklabs_bank.Address_Data_Raw")
      .load()
  )
  df_parsed = df_raw.select(
      F.col("raw_address_id"),
      F.col("source_system"),
      F.col("raw_customer_id"),
      F.upper(F.col("raw_address_type")).alias("address_type_id"),
      F.col("street_address_line1"),
      F.col("street_address_line2"),
      F.col("city_name"),
      F.col("state_or_province_name"),
      F.col("postal_code_text"),
      F.upper(F.col("country_code_text")).alias("country_code_alpha2"),
      F.when(
          F.upper(F.col("is_primary_address_flag_text")).isin("Y", "TRUE", "1"),
          True,
      )
      .when(
          F.upper(F.col("is_primary_address_flag_text")).isin(
              "N", "FALSE", "0"
          ),
          False,
      )
      .otherwise(None)
      .cast(BooleanType())
      .alias("is_primary_address"),
      F.to_date(F.col("valid_from_date_text"), "yyyy-MM-dd").alias(
          "valid_from_date"
      ),
      F.to_date(F.col("valid_to_date_text"), "yyyy-MM-dd").alias(
          "valid_to_date"
      ),
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Address_Data_Parsed")

  spark.stop()


if __name__ == "__main__":
  main()