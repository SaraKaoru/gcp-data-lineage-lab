import uuid
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, DecimalType, StringType


def save_table(df, table_name):
  print(f"Saving table: {table_name}")
  df.write.format("bigquery").mode("overwrite").option(
      "writeMethod", "direct"
  ).option("table", table_name).save(table_name)


def read_table(spark, table_name):
  return spark.read.format("bigquery").option("table", table_name).load()


def main():
  spark = SparkSession.builder.appName(
      "Part03_AccountEmployeeSetup"
  ).getOrCreate()

  uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())
  spark.udf.register("uuid", uuid_udf)

  print(
      "--- Part 3: Master Account, Linkages, Transactions, Employee Data"
      " Start ---"
  )

  # Table 21: Account_Status_Reference
  df = spark.createDataFrame(
      [
          ("OPEN", "Open and active", True, False),
          ("CLOSED", "Permanently closed", False, True),
          ("DORMANT", "Inactive for a long period", True, False),
          ("FROZEN", "Account is frozen", False, False),
      ],
      [
          "account_status_code",
          "account_status_description",
          "is_active",
          "is_closed",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Account_Status_Reference",
  )

  # Table 22: Account_Master
  df_validated = read_table(
      spark, "qwiklabs_bank.Account_Data_Validated"
  ).filter(F.col("validation_status") == "Valid")
  df_master = (
      df_validated.groupBy(
          "raw_account_id",
          "source_system",
          "account_type_code",
          "account_type_name",
          "product_category",
          "open_date",
          "close_date",
          "currency_code",
          "account_status_text",
          "overdraft_limit",
      )
      .agg(
          F.min("validation_timestamp").alias("created_timestamp"),
          F.max("validation_timestamp").alias("last_updated_timestamp"),
      )
      .withColumn("account_master_id", uuid_udf())
      .select(
          "account_master_id",
          F.col("raw_account_id").alias("primary_raw_account_id"),
          F.col("source_system").alias("source_system_origin"),
          "account_type_code",
          "account_type_name",
          "product_category",
          "open_date",
          "close_date",
          "currency_code",
          F.upper(F.col("account_status_text")).alias("account_status_code"),
          "overdraft_limit",
          "created_timestamp",
          "last_updated_timestamp",
      )
  )
  save_table(df_master, "qwiklabs_bank.Account_Master")

  # Table 23: Customer_Account_Link
  df_acct_validated = read_table(
      spark, "qwiklabs_bank.Account_Data_Validated"
  ).alias("av")
  df_cust_master = read_table(spark, "qwiklabs_bank.Customer_Master").alias(
      "cm"
  )
  df_acct_master = read_table(spark, "qwiklabs_bank.Account_Master").alias("am")
  df_link = (
      df_acct_validated.filter(F.col("validation_status") == "Valid")
      .withColumn("raw_cust_id", F.explode(F.col("raw_customer_id_array")))
      .join(
          df_cust_master,
          F.col("raw_cust_id") == F.col("cm.primary_raw_customer_id"),
      )
      .join(
          df_acct_master,
          F.col("av.raw_account_id") == F.col("am.primary_raw_account_id"),
      )
      .select(
          "cm.customer_master_id",
          "am.account_master_id",
          F.lit("PRIMARY_OWNER").alias("relationship_type"),
          F.col("am.open_date").alias("effective_start_date"),
          F.lit(None).cast(DateType()).alias("effective_end_date"),
      )
      .withColumn("link_established_timestamp", F.current_timestamp())
  )
  save_table(df_link, "qwiklabs_bank.Customer_Account_Link")

  # Table 24: Transaction_Data_Raw
  df = spark.createDataFrame(
      [
          (
              "TXN001",
              "CoreBanking",
              "ACC001",
              None,
              "DEBIT",
              "75.50",
              "USD",
              "2025-07-17T10:00:00Z",
              "2025-07-17",
              "Grocery Store",
              "FoodMart",
              "5411",
              "POS",
          ),
          (
              "TXN002",
              "CoreBanking",
              "ACC002",
              None,
              "CREDIT",
              "2500.00",
              "USD",
              "2025-07-15T09:00:00Z",
              "2025-07-15",
              "Paycheck",
              None,
              None,
              "DirectDeposit",
          ),
          (
              "TXN003",
              "CoreBanking",
              "ACC003",
              "ACC001",
              "XFER_IN",
              "200.00",
              "USD",
              "2025-07-18T11:30:00Z",
              "2025-07-18",
              "Transfer from savings",
              None,
              None,
              "Online",
          ),
      ],
      [
          "raw_transaction_id",
          "source_system",
          "raw_account_id",
          "raw_contra_account_id",
          "transaction_type_raw",
          "amount_text",
          "currency_raw",
          "transaction_timestamp_text",
          "posting_date_text",
          "description_raw",
          "merchant_name_raw",
          "merchant_category_code_raw",
          "transaction_channel",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Transaction_Data_Raw",
  )

  # Table 25: Transaction_Data_Parsed
  df_raw = read_table(spark, "qwiklabs_bank.Transaction_Data_Raw")
  df_parsed = df_raw.select(
      "raw_transaction_id",
      "source_system",
      "raw_account_id",
      "raw_contra_account_id",
      F.upper(F.col("transaction_type_raw")).alias("transaction_type_code"),
      F.col("amount_text").cast(DecimalType(18, 2)).alias("transaction_amount"),
      F.upper(F.col("currency_raw")).alias("currency_code"),
      F.to_timestamp(F.col("transaction_timestamp_text")).alias(
          "transaction_timestamp"
      ),
      F.to_date(F.col("posting_date_text")).alias("posting_date"),
      "description_raw",
      "merchant_name_raw",
      "merchant_category_code_raw",
      "transaction_channel",
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Transaction_Data_Parsed")

  # Table 26: Branch_Details_Enriched
  # This enrichment is simplified as we don't have a branch-address link yet.
  # In a real scenario, this would join Branch_Details, Branch_Address_Link, and Address_Master.
  df_branch = read_table(spark, "qwiklabs_bank.Branch_Details").alias("b")
  df_enriched = df_branch.select(
      "b.branch_id",
      "b.branch_name",
      "b.branch_code",
      F.col("b.region").alias("branch_region"),
      "b.opening_date",
      "b.has_atm",
      "b.has_drive_thru",
      F.lit(None).cast(StringType()).alias("address_master_id"),
      F.lit(None).cast(StringType()).alias("street_address_line1"),
      F.lit(None).cast(StringType()).alias("street_address_line2"),
      F.lit(None).cast(StringType()).alias("city_name"),
      F.lit(None).cast(StringType()).alias("state_or_province_name"),
      F.lit(None).cast(StringType()).alias("postal_code_text"),
      F.lit(None).cast(StringType()).alias("country_code_alpha2"),
      F.col("b.load_timestamp").alias("branch_load_timestamp"),
      F.lit(None).cast("timestamp").alias("address_link_timestamp"),
  )
  save_table(df_enriched, "qwiklabs_bank.Branch_Details_Enriched")

  # Table 27: Employment_Status_Reference
  df = spark.createDataFrame(
      [
          ("ACTIVE", "Currently Employed", True),
          ("TERMINATED", "Employment Ended", False),
          ("ON_LEAVE", "On Leave", False),
      ],
      ["employment_status_code", "status_description", "is_currently_employed"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Employment_Status_Reference",
  )

  # Table 28: Employee_Data_Raw
  df = spark.createDataFrame(
      [
          (
              "EMP001",
              "HRIS",
              "Manager",
              "Mike",
              "SSN1",
              "M",
              "1975-02-10",
              "Branch Manager",
              "Retail Banking",
              None,
              "2009-08-01",
              None,
              "ACTIVE",
              "mgr.mike@chevonn.com",
              "111-222-3333",
              "B001",
          ),
          (
              "EMP002",
              "HRIS",
              "Agent",
              "Amy",
              "SSN2",
              "F",
              "1992-11-20",
              "Teller I",
              "Retail Banking",
              "EMP001",
              "2021-05-15",
              "2021-05-15",
              "ACTIVE",
              "agent.amy@chevonn.com",
              "111-222-4444",
              "B001",
          ),
      ],
      [
          "raw_employee_id",
          "source_system",
          "first_name_raw",
          "last_name_raw",
          "national_identifier_raw",
          "gender_raw",
          "date_of_birth_text",
          "job_title_raw",
          "department_raw",
          "manager_raw_employee_id",
          "hire_date_text",
          "termination_date_text",
          "status_raw",
          "work_email_raw",
          "work_phone_raw",
          "raw_branch_id",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Employee_Data_Raw",
  )

  # Table 29: Employee_Data_Parsed
  df_raw = read_table(spark, "qwiklabs_bank.Employee_Data_Raw")
  df_parsed = df_raw.select(
      "raw_employee_id",
      "source_system",
      F.col("first_name_raw").alias("first_name"),
      F.col("last_name_raw").alias("last_name"),
      "national_identifier_raw",
      F.upper(F.col("gender_raw")).alias("gender"),
      F.to_date(F.col("date_of_birth_text")).alias("date_of_birth"),
      F.trim(F.col("job_title_raw")).alias("job_title_text"),
      F.trim(F.col("department_raw")).alias("department_text"),
      "manager_raw_employee_id",
      F.to_date(F.col("hire_date_text")).alias("hire_date"),
      F.to_date(F.col("termination_date_text")).alias("termination_date"),
      F.upper(F.col("status_raw")).alias("employment_status_code"),
      F.col("work_email_raw").alias("work_email"),
      F.col("work_phone_raw").alias("work_phone"),
      "raw_branch_id",
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Employee_Data_Parsed")

  # Table 30: Department_Reference
  df = spark.createDataFrame(
      [
          ("RBB", "Retail Banking", "CC100", "Consumer"),
          ("IT", "Information Technology", "CC900", "Corporate"),
      ],
      ["department_code", "department_name", "cost_center_id", "division"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Department_Reference",
  )

  # Table 31: Job_Title_Reference
  df = spark.createDataFrame(
      [
          ("BRMGR", "Branch Manager", "Management", 5, True),
          ("TELLR1", "Teller I", "Customer Service", 2, False),
      ],
      [
          "job_title_code",
          "job_title_name",
          "job_family",
          "job_level",
          "is_managerial",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Job_Title_Reference",
  )

  spark.stop()


if __name__ == "__main__":
  main()