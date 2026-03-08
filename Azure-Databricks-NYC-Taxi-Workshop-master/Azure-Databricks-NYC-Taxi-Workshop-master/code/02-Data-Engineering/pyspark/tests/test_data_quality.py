import pytest
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder \
        .master("local[1]") \
        .appName("test-loadReferenceData") \
        .getOrCreate()
    yield spark
    spark.stop()

# ============================================================
# SCHEMAS
# ============================================================

taxiZoneSchema = StructType([
    StructField("location_id", StringType(), True),
    StructField("borough", StringType(), True),
    StructField("zone", StringType(), True),
    StructField("service_zone", StringType(), True)])

tripMonthSchema = StructType([
    StructField("trip_month", StringType(), True),
    StructField("month_name_short", StringType(), True),
    StructField("month_name_full", StringType(), True)])

rateCodeSchema = StructType([
    StructField("rate_code_id", IntegerType(), True),
    StructField("description", StringType(), True)])

paymentTypeSchema = StructType([
    StructField("payment_type", IntegerType(), True),
    StructField("abbreviation", StringType(), True),
    StructField("description", StringType(), True)])

tripTypeSchema = StructType([
    StructField("trip_type", IntegerType(), True),
    StructField("description", StringType(), True)])

vendorSchema = StructType([
    StructField("vendor_id", IntegerType(), True),
    StructField("abbreviation", StringType(), True),
    StructField("description", StringType(), True)])

# ============================================================
# 1. TAXI ZONE
# ============================================================

def test_taxizone_pass(spark, tmp_path):
    data = [Row(location_id="1", borough="Manhattan", zone="Midtown", service_zone="Yellow"),
            Row(location_id="2", borough="Brooklyn", zone="Downtown", service_zone="Green")]
    df = spark.createDataFrame(data, taxiZoneSchema)
    assert df.count() == 2

def test_taxizone_fail_null(spark):
    data = [Row(location_id=None, borough="Manhattan", zone="Midtown", service_zone="Yellow"),
            Row(location_id="2", borough="Brooklyn", zone="Downtown", service_zone="Green")]
    df = spark.createDataFrame(data, taxiZoneSchema)
    assert df.filter(df["location_id"].isNull()).count() > 0

def test_taxizone_fail_duplicate(spark):
    data = [Row(location_id="1", borough="Manhattan", zone="Midtown", service_zone="Yellow"),
            Row(location_id="1", borough="Brooklyn", zone="Downtown", service_zone="Green")]
    df = spark.createDataFrame(data, taxiZoneSchema)
    assert df.select("location_id").distinct().count() != df.count()

# ============================================================
# 2. TRIP MONTH
# ============================================================

def test_tripmonth_pass(spark):
    data = [Row(trip_month="1", month_name_short="Jan", month_name_full="January"),
            Row(trip_month="2", month_name_short="Feb", month_name_full="February")]
    df = spark.createDataFrame(data, tripMonthSchema)
    assert df.count() == 2

def test_tripmonth_fail_null(spark):
    data = [Row(trip_month=None, month_name_short="Jan", month_name_full="January"),
            Row(trip_month="2", month_name_short="Feb", month_name_full="February")]
    df = spark.createDataFrame(data, tripMonthSchema)
    assert df.filter(df["trip_month"].isNull()).count() > 0

def test_tripmonth_fail_duplicate(spark):
    data = [Row(trip_month="1", month_name_short="Jan", month_name_full="January"),
            Row(trip_month="1", month_name_short="Jan", month_name_full="January")]
    df = spark.createDataFrame(data, tripMonthSchema)
    assert df.select("trip_month").distinct().count() != df.count()

# ============================================================
# 3. RATE CODE
# ============================================================

def test_ratecode_pass(spark):
    data = [Row(rate_code_id=1, description="Standard Rate"),
            Row(rate_code_id=2, description="JFK")]
    df = spark.createDataFrame(data, rateCodeSchema)
    assert df.count() == 2

def test_ratecode_fail_null(spark):
    data = [Row(rate_code_id=None, description="Standard Rate"),
            Row(rate_code_id=2, description="JFK")]
    df = spark.createDataFrame(data, rateCodeSchema)
    assert df.filter(df["rate_code_id"].isNull()).count() > 0

def test_ratecode_fail_duplicate(spark):
    data = [Row(rate_code_id=1, description="Standard Rate"),
            Row(rate_code_id=1, description="Standard Rate")]
    df = spark.createDataFrame(data, rateCodeSchema)
    assert df.select("rate_code_id").distinct().count() != df.count()

# ============================================================
# 4. PAYMENT TYPE
# ============================================================

def test_paymenttype_pass(spark):
    data = [Row(payment_type=1, abbreviation="CRD", description="Credit Card"),
            Row(payment_type=2, abbreviation="CSH", description="Cash")]
    df = spark.createDataFrame(data, paymentTypeSchema)
    assert df.count() == 2

def test_paymenttype_fail_null(spark):
    data = [Row(payment_type=None, abbreviation="CRD", description="Credit Card"),
            Row(payment_type=2, abbreviation="CSH", description="Cash")]
    df = spark.createDataFrame(data, paymentTypeSchema)
    assert df.filter(df["payment_type"].isNull()).count() > 0

def test_paymenttype_fail_duplicate(spark):
    data = [Row(payment_type=1, abbreviation="CRD", description="Credit Card"),
            Row(payment_type=1, abbreviation="CRD", description="Credit Card")]
    df = spark.createDataFrame(data, paymentTypeSchema)
    assert df.select("payment_type").distinct().count() != df.count()

# ============================================================
# 5. TRIP TYPE
# ============================================================

def test_triptype_pass(spark):
    data = [Row(trip_type=1, description="Street Hail"),
            Row(trip_type=2, description="Dispatch")]
    df = spark.createDataFrame(data, tripTypeSchema)
    assert df.count() == 2

def test_triptype_fail_null(spark):
    data = [Row(trip_type=None, description="Street Hail"),
            Row(trip_type=2, description="Dispatch")]
    df = spark.createDataFrame(data, tripTypeSchema)
    assert df.filter(df["trip_type"].isNull()).count() > 0

def test_triptype_fail_duplicate(spark):
    data = [Row(trip_type=1, description="Street Hail"),
            Row(trip_type=1, description="Street Hail")]
    df = spark.createDataFrame(data, tripTypeSchema)
    assert df.select("trip_type").distinct().count() != df.count()

# ============================================================
# 6. VENDOR
# ============================================================

def test_vendor_pass(spark):
    data = [Row(vendor_id=1, abbreviation="CMT", description="Creative Mobile Technologies"),
            Row(vendor_id=2, abbreviation="VTS", description="Verifone Transport Systems")]
    df = spark.createDataFrame(data, vendorSchema)
    assert df.count() == 2

def test_vendor_fail_null(spark):
    data = [Row(vendor_id=None, abbreviation="CMT", description="Creative Mobile Technologies"),
            Row(vendor_id=2, abbreviation="VTS", description="Verifone Transport Systems")]
    df = spark.createDataFrame(data, vendorSchema)
    assert df.filter(df["vendor_id"].isNull()).count() > 0

def test_vendor_fail_duplicate(spark):
    data = [Row(vendor_id=1, abbreviation="CMT", description="Creative Mobile Technologies"),
            Row(vendor_id=1, abbreviation="CMT", description="Creative Mobile Technologies")]
    df = spark.createDataFrame(data, vendorSchema)
    assert df.select("vendor_id").distinct().count() != df.count()