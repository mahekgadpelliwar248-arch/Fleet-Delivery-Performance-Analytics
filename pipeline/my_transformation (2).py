
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Source Volume path
SOURCE_PATH = "/Volumes/logistics/logistics_schema/landing/"

# Read CSV files using Auto Loader
def read_csv(file_name):

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )


# Add Bronze metadata columns
def add_bronze_metadata(df):

    return (
        df
        .withColumn(
            "ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "source_file_name",
            F.element_at(
                F.split(F.col("_metadata.file_path"), "/"),
                -1
            )
        )
    )


# Bronze Drivers
@dp.table(name="bronze_drivers")
def bronze_drivers():

    return add_bronze_metadata(
        read_csv("drivers (1).csv")
    )


# Bronze Vehicles
@dp.table(name="bronze_vehicles")
def bronze_vehicles():

    return add_bronze_metadata(
        read_csv("vehicles (1).csv")
    )


# Bronze Routes
@dp.table(name="bronze_routes")
def bronze_routes():

    return add_bronze_metadata(
        read_csv("routes.csv")
    )


# Bronze Deliveries
@dp.table(name="bronze_deliveries")
def bronze_deliveries():

    return add_bronze_metadata(
        read_csv("deliveries (1).csv")
    )


# ==============================
# SILVER LAYER - DRIVERS
# ==============================

def drivers_silver_data():

    df = spark.read.table("bronze_drivers")

    df = (
        df
        .withColumn("driver_id", F.trim("driver_id"))
        .withColumn("driver_name", F.initcap(F.trim("driver_name")))
        .withColumn("hub_id", F.trim("hub_id"))
        .withColumn("hub_name", F.initcap(F.trim("hub_name")))
        .withColumn("driver_status", F.upper(F.trim("driver_status")))
        .withColumn(
            "experience_years",
            F.expr("try_cast(experience_years AS INT)")
        )
        .withColumn(
            "hire_date",
            F.to_date("hire_date", "yyyy-MM-dd")
        )
    )

    from pyspark.sql.window import Window

    window_spec = Window.partitionBy("driver_id")

    df = df.withColumn(
        "duplicate_count",
        F.count("*").over(window_spec)
    )

    df = df.withColumn(
        "validation_reason",
        F.concat_ws(
            ";",
            F.when(
                F.col("driver_id").isNull() |
                (F.col("driver_id") == ""),
                "MISSING_DRIVER_ID"
            ),
            F.when(
                F.col("driver_name").isNull() |
                (F.col("driver_name") == ""),
                "MISSING_DRIVER_NAME"
            ),
            F.when(
                F.col("hub_id").isNull() |
                (F.col("hub_id") == ""),
                "MISSING_HUB_ID"
            ),
            F.when(
                F.col("experience_years").isNull() |
                (F.col("experience_years") < 0) |
                (F.col("experience_years") > 50),
                "INVALID_EXPERIENCE"
            ),
            F.when(
                F.col("hire_date").isNull() |
                (F.col("hire_date") > F.current_date()),
                "INVALID_HIRE_DATE"
            ),
            F.when(
                ~F.col("driver_status").isin(
                    "ACTIVE", "ON_LEAVE", "INACTIVE"
                ),
                "INVALID_DRIVER_STATUS"
            ),
            F.when(
                F.col("duplicate_count") > 1,
                "DUPLICATE_DRIVER_ID"
            )
        )
    )

    return df.withColumn(
        "record_status",
        F.when(
            F.col("validation_reason") == "",
            "VALID"
        ).otherwise("REJECTED")
    )


@dp.materialized_view(name="silver_drivers_validated")
def silver_drivers_validated():
    return drivers_silver_data()


@dp.materialized_view(name="silver_drivers")
def silver_drivers():
    return (
        spark.read.table("silver_drivers_validated")
        .filter(F.col("record_status") == "VALID")
        .drop("duplicate_count")
    )


@dp.materialized_view(name="silver_drivers_rejected")
def silver_drivers_rejected():
    return (
        spark.read.table("silver_drivers_validated")
        .filter(F.col("record_status") == "REJECTED")
        .withColumn("rejected_timestamp", F.current_timestamp())
    )


# ==============================
# SILVER LAYER - VEHICLES
# ==============================

from pyspark.sql.window import Window

def vehicles_silver_data():

    df = spark.read.table("bronze_vehicles")

    df = (
        df
        .withColumn("vehicle_id", F.trim("vehicle_id"))
        .withColumn(
            "registration_number",
            F.upper(F.trim("registration_number"))
        )
        .withColumn("vehicle_type", F.upper(F.trim("vehicle_type")))
        .withColumn("hub_id", F.trim("hub_id"))
        .withColumn("hub_name", F.initcap(F.trim("hub_name")))
        .withColumn(
            "capacity_kg",
            F.expr("try_cast(capacity_kg AS DOUBLE)")
        )
        .withColumn(
            "purchase_date",
            F.to_date("purchase_date", "yyyy-MM-dd")
        )
        .withColumn(
            "vehicle_status",
            F.upper(F.trim("vehicle_status"))
        )
    )

    window_spec = Window.partitionBy("vehicle_id")

    df = df.withColumn(
        "duplicate_count",
        F.count("*").over(window_spec)
    )

    df = df.withColumn(
        "validation_reason",
        F.concat_ws(
            ";",
            F.when(
                F.col("vehicle_id").isNull() |
                (F.col("vehicle_id") == ""),
                "MISSING_VEHICLE_ID"
            ),
            F.when(
                F.col("registration_number").isNull() |
                (F.col("registration_number") == ""),
                "MISSING_REGISTRATION"
            ),
            F.when(
                F.col("hub_id").isNull() |
                (F.col("hub_id") == ""),
                "MISSING_HUB_ID"
            ),
            F.when(
                F.col("vehicle_type").isNull() |
                (~F.col("vehicle_type").isin("BIKE", "VAN", "TRUCK")),
                "INVALID_VEHICLE_TYPE"
            ),
            F.when(
                F.col("capacity_kg").isNull() |
                (F.col("capacity_kg") <= 0),
                "INVALID_CAPACITY"
            ),
            F.when(
                F.col("purchase_date").isNull() |
                (F.col("purchase_date") > F.current_date()),
                "INVALID_PURCHASE_DATE"
            ),
            F.when(
                F.col("vehicle_status").isNull() |
                (~F.col("vehicle_status").isin(
                    "ACTIVE", "MAINTENANCE", "RETIRED"
                )),
                "INVALID_VEHICLE_STATUS"
            ),
            F.when(
                F.col("duplicate_count") > 1,
                "DUPLICATE_VEHICLE_ID"
            )
        )
    )

    return df.withColumn(
        "record_status",
        F.when(
            F.col("validation_reason") == "",
            "VALID"
        ).otherwise("REJECTED")
    )


@dp.materialized_view(name="silver_vehicles_validated")
def silver_vehicles_validated():
    return vehicles_silver_data()


@dp.materialized_view(name="silver_vehicles")
def silver_vehicles():
    return (
        spark.read.table("silver_vehicles_validated")
        .filter(F.col("record_status") == "VALID")
        .drop("duplicate_count")
    )


@dp.materialized_view(name="silver_vehicles_rejected")
def silver_vehicles_rejected():
    return (
        spark.read.table("silver_vehicles_validated")
        .filter(F.col("record_status") == "REJECTED")
        .withColumn("rejected_timestamp", F.current_timestamp())
    )


# ==============================
# SILVER LAYER - ROUTES
# ==============================

def routes_silver_data():

    df = spark.read.table("bronze_routes")

    df = (
        df
        .withColumn("route_id", F.trim("route_id"))
        .withColumn("origin_hub_id", F.trim("origin_hub_id"))
        .withColumn(
            "origin_hub_name",
            F.initcap(F.trim("origin_hub_name"))
        )
        .withColumn(
            "destination_city",
            F.initcap(F.trim("destination_city"))
        )
        .withColumn(
            "distance_km",
            F.expr("try_cast(distance_km AS DOUBLE)")
        )
        .withColumn("route_type", F.upper(F.trim("route_type")))
        .withColumn(
            "standard_hours",
            F.expr("try_cast(standard_hours AS DOUBLE)")
        )
    )

    window_spec = Window.partitionBy("route_id")

    df = df.withColumn(
        "duplicate_count",
        F.count("*").over(window_spec)
    )

    df = df.withColumn(
        "validation_reason",
        F.concat_ws(
            ";",
            F.when(
                F.col("route_id").isNull() |
                (F.col("route_id") == ""),
                "MISSING_ROUTE_ID"
            ),
            F.when(
                F.col("origin_hub_id").isNull() |
                (F.col("origin_hub_id") == ""),
                "MISSING_HUB_ID"
            ),
            F.when(
                F.col("destination_city").isNull() |
                (F.col("destination_city") == ""),
                "MISSING_DESTINATION"
            ),
            F.when(
                F.col("distance_km").isNull() |
                (F.col("distance_km") <= 0),
                "INVALID_DISTANCE"
            ),
            F.when(
                F.col("route_type").isNull() |
                (~F.col("route_type").isin("CITY", "INTERCITY")),
                "INVALID_ROUTE_TYPE"
            ),
            F.when(
                F.col("standard_hours").isNull() |
                (F.col("standard_hours") <= 0),
                "INVALID_STANDARD_HOURS"
            ),
            F.when(
                F.col("duplicate_count") > 1,
                "DUPLICATE_ROUTE_ID"
            )
        )
    )

    return df.withColumn(
        "record_status",
        F.when(
            F.col("validation_reason") == "",
            "VALID"
        ).otherwise("REJECTED")
    )


@dp.materialized_view(name="silver_routes_validated")
def silver_routes_validated():
    return routes_silver_data()


@dp.materialized_view(name="silver_routes")
def silver_routes():
    return (
        spark.read.table("silver_routes_validated")
        .filter(F.col("record_status") == "VALID")
        .drop("duplicate_count")
    )


@dp.materialized_view(name="silver_routes_rejected")
def silver_routes_rejected():
    return (
        spark.read.table("silver_routes_validated")
        .filter(F.col("record_status") == "REJECTED")
        .withColumn("rejected_timestamp", F.current_timestamp())
    )


# ==============================
# SILVER LAYER - DELIVERIES
# ==============================

def deliveries_silver_data():

    df = spark.read.table("bronze_deliveries")

    df = (
        df
        .withColumn("delivery_id", F.trim("delivery_id"))
        .withColumn("route_id", F.trim("route_id"))
        .withColumn("driver_id", F.trim("driver_id"))
        .withColumn("vehicle_id", F.trim("vehicle_id"))
        .withColumn(
            "dispatch_time",
            F.to_timestamp("dispatch_time", "yyyy-MM-dd HH:mm:ss")
        )
        .withColumn(
            "promised_delivery_time",
            F.to_timestamp("promised_delivery_time", "yyyy-MM-dd HH:mm:ss")
        )
        .withColumn(
            "actual_delivery_time",
            F.to_timestamp("actual_delivery_time", "yyyy-MM-dd HH:mm:ss")
        )
        .withColumn(
            "package_weight_kg",
            F.expr("try_cast(package_weight_kg AS DOUBLE)")
        )
        .withColumn(
            "delivery_status",
            F.upper(F.trim("delivery_status"))
        )
        .withColumn(
            "delay_reason",
            F.upper(F.trim("delay_reason"))
        )
    )

    window_spec = Window.partitionBy("delivery_id")

    df = df.withColumn(
        "duplicate_count",
        F.count("*").over(window_spec)
    )

    valid_reasons = [
        "TRAFFIC",
        "WEATHER",
        "VEHICLE_BREAKDOWN",
        "CUSTOMER_UNAVAILABLE",
        "ADDRESS_ISSUE"
    ]

    df = df.withColumn(
        "validation_reason",
        F.concat_ws(
            ";",
            F.when(
                F.col("delivery_id").isNull() |
                (F.col("delivery_id") == ""),
                "MISSING_DELIVERY_ID"
            ),
            F.when(
                F.col("route_id").isNull() |
                (F.col("route_id") == ""),
                "MISSING_ROUTE_ID"
            ),
            F.when(
                F.col("driver_id").isNull() |
                (F.col("driver_id") == ""),
                "MISSING_DRIVER_ID"
            ),
            F.when(
                F.col("vehicle_id").isNull() |
                (F.col("vehicle_id") == ""),
                "MISSING_VEHICLE_ID"
            ),
            F.when(
                F.col("dispatch_time").isNull(),
                "INVALID_DISPATCH_TIME"
            ),
            F.when(
                F.col("promised_delivery_time").isNull() |
                (F.col("promised_delivery_time") <= F.col("dispatch_time")),
                "INVALID_PROMISED_TIME"
            ),
            F.when(
                F.col("package_weight_kg").isNull() |
                (F.col("package_weight_kg") <= 0),
                "INVALID_PACKAGE_WEIGHT"
            ),
            F.when(
                ~F.col("delivery_status").isin(
                    "DELIVERED", "FAILED", "IN_TRANSIT"
                ),
                "INVALID_DELIVERY_STATUS"
            ),
            F.when(
                (
                    (F.col("delivery_status") == "DELIVERED") &
                    (
                        F.col("actual_delivery_time").isNull() |
                        (F.col("actual_delivery_time") <= F.col("dispatch_time"))
                    )
                ) |
                (
                    (F.col("delivery_status").isin("FAILED", "IN_TRANSIT")) &
                    F.col("actual_delivery_time").isNotNull()
                ),
                "DELIVERY_STATUS_MISMATCH"
            ),
            F.when(
                F.col("delay_reason").isNotNull() &
                (F.col("delay_reason") != "") &
                (~F.col("delay_reason").isin(*valid_reasons)),
                "INVALID_DELAY_REASON"
            ),
            F.when(
                F.col("duplicate_count") > 1,
                "DUPLICATE_DELIVERY_ID"
            )
        )
    )

    return df.withColumn(
        "record_status",
        F.when(
            F.col("validation_reason") == "",
            "VALID"
        ).otherwise("REJECTED")
    )


@dp.materialized_view(name="silver_deliveries_validated")
def silver_deliveries_validated():
    return deliveries_silver_data()


@dp.materialized_view(name="silver_deliveries")
def silver_deliveries():
    return (
        spark.read.table("silver_deliveries_validated")
        .filter(F.col("record_status") == "VALID")
        .drop("duplicate_count")
    )


@dp.materialized_view(name="silver_deliveries_rejected")
def silver_deliveries_rejected():
    return (
        spark.read.table("silver_deliveries_validated")
        .filter(F.col("record_status") == "REJECTED")
        .withColumn("rejected_timestamp", F.current_timestamp())
    )


# ==========================================
# GOLD LAYER - DELIVERY PERFORMANCE
# ==========================================

@dp.materialized_view(name="gold_delivery_performance")
def gold_delivery_performance():

    deliveries = spark.read.table("silver_deliveries")
    routes = spark.read.table("silver_routes")

    df = deliveries.join(
        routes.select(
            "route_id",
            "origin_hub_id",
            "origin_hub_name",
            "route_type"
        ),
        on="route_id",
        how="left"
    )
    df = (
        df
        .withColumn("origin_hub_id", F.coalesce(F.col("origin_hub_id"), F.lit("UNKNOWN")))
        .withColumn("origin_hub_name", F.coalesce(F.col("origin_hub_name"), F.lit("UNKNOWN")))
        .withColumn("route_type", F.coalesce(F.col("route_type"), F.lit("UNKNOWN")))
    )
    df = (
        df
        .withColumn("dispatch_date", F.to_date("dispatch_time"))
        .withColumn(
            "is_delivered",
            F.when(F.col("delivery_status") == "DELIVERED", 1).otherwise(0)
        )
        .withColumn(
            "is_on_time",
            F.when(
                (F.col("delivery_status") == "DELIVERED") &
                (F.col("actual_delivery_time") <= F.col("promised_delivery_time")),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_late",
            F.when(
                (F.col("delivery_status") == "DELIVERED") &
                (F.col("actual_delivery_time") > F.col("promised_delivery_time")),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_failed",
            F.when(F.col("delivery_status") == "FAILED", 1).otherwise(0)
        )
        .withColumn(
            "is_in_transit",
            F.when(F.col("delivery_status") == "IN_TRANSIT", 1).otherwise(0)
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late") == 1,
                (F.unix_timestamp("actual_delivery_time") -
                 F.unix_timestamp("promised_delivery_time")) / 60
            ).otherwise(0)
        )
    )

    result = df.groupBy(
        "dispatch_date",
        "origin_hub_id",
        "origin_hub_name",
        "route_type"
    ).agg(
        F.count("*").alias("total_deliveries"),
        F.sum("is_delivered").alias("delivered_deliveries"),
        F.sum("is_on_time").alias("on_time_deliveries"),
        F.sum("is_late").alias("late_deliveries"),
        F.sum("is_failed").alias("failed_deliveries"),
        F.sum("is_in_transit").alias("in_transit_deliveries"),
        F.sum("delay_minutes").alias("total_delay_minutes"),
        F.sum(
            F.when(
                (F.col("is_late") == 1) &
                (F.col("delay_reason") == "TRAFFIC"), 1
            ).otherwise(0)
        ).alias("delayed_by_traffic"),
        F.sum(
            F.when(
                (F.col("is_late") == 1) &
                (F.col("delay_reason") == "WEATHER"), 1
            ).otherwise(0)
        ).alias("delayed_by_weather"),
        F.sum(
            F.when(
                (F.col("is_late") == 1) &
                (F.col("delay_reason") == "VEHICLE_BREAKDOWN"), 1
            ).otherwise(0)
        ).alias("delayed_by_breakdown"),
        F.sum(
            F.when(
                (F.col("is_late") == 1) &
                (F.col("delay_reason") == "CUSTOMER_UNAVAILABLE"), 1
            ).otherwise(0)
        ).alias("delayed_by_customer"),
        F.sum(
            F.when(
                (F.col("is_late") == 1) &
                (F.col("delay_reason") == "ADDRESS_ISSUE"), 1
            ).otherwise(0)
        ).alias("delayed_by_address")
    )

    return (
        result
        .withColumn(
            "on_time_rate_percentage",
            F.round(
                F.when(
                    F.col("delivered_deliveries") > 0,
                    F.col("on_time_deliveries") /
                    F.col("delivered_deliveries") * 100
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "avg_delay_minutes",
            F.round(
                F.when(
                    F.col("late_deliveries") > 0,
                    F.col("total_delay_minutes") /
                    F.col("late_deliveries")
                ).otherwise(0),
                2
            )
        )
    )


# ==========================================
# GOLD LAYER - ROUTE PERFORMANCE
# ==========================================

@dp.materialized_view(name="gold_route_performance")
def gold_route_performance():

    deliveries = spark.read.table("silver_deliveries")
    routes = spark.read.table("silver_routes")

    df = deliveries.join(
        routes,
        on="route_id",
        how="left"
    )

    df = (
        df
        .withColumn(
            "is_delivered",
            F.when(F.col("delivery_status") == "DELIVERED", 1).otherwise(0)
        )
        .withColumn(
            "is_on_time",
            F.when(
                (F.col("delivery_status") == "DELIVERED") &
                (F.col("actual_delivery_time") <= F.col("promised_delivery_time")),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_late",
            F.when(
                (F.col("delivery_status") == "DELIVERED") &
                (F.col("actual_delivery_time") > F.col("promised_delivery_time")),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_failed",
            F.when(F.col("delivery_status") == "FAILED", 1).otherwise(0)
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late") == 1,
                (F.unix_timestamp("actual_delivery_time") -
                 F.unix_timestamp("promised_delivery_time")) / 60
            ).otherwise(0)
        )
        .withColumn(
            "transit_minutes",
            F.when(
                F.col("is_delivered") == 1,
                (F.unix_timestamp("actual_delivery_time") -
                 F.unix_timestamp("dispatch_time")) / 60
            ).otherwise(0)
        )
    )

    result = df.groupBy(
        "route_id",
        "origin_hub_id",
        "origin_hub_name",
        "destination_city",
        "route_type",
        "distance_km"
    ).agg(
        F.count("*").alias("total_deliveries"),
        F.sum("is_delivered").alias("delivered_deliveries"),
        F.sum("is_on_time").alias("on_time_deliveries"),
        F.sum("is_late").alias("late_deliveries"),
        F.sum("is_failed").alias("failed_deliveries"),
        F.sum("delay_minutes").alias("total_delay_minutes"),
        F.sum("transit_minutes").alias("total_transit_minutes")
    )

    return (
        result
        .withColumn(
            "on_time_rate_percentage",
            F.round(
                F.when(
                    F.col("delivered_deliveries") > 0,
                    F.col("on_time_deliveries") /
                    F.col("delivered_deliveries") * 100
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "avg_delay_minutes",
            F.round(
                F.when(
                    F.col("late_deliveries") > 0,
                    F.col("total_delay_minutes") /
                    F.col("late_deliveries")
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "failure_rate_percentage",
            F.round(
                F.when(
                    (F.col("delivered_deliveries") +
                     F.col("failed_deliveries")) > 0,
                    F.col("failed_deliveries") /
                    (F.col("delivered_deliveries") +
                     F.col("failed_deliveries")) * 100
                ).otherwise(0),
                2
            )
        )
    )


# ==========================================
# GOLD LAYER - DRIVER PERFORMANCE
# ==========================================

@dp.materialized_view(name="gold_driver_performance")
def gold_driver_performance():

    deliveries = spark.read.table("silver_deliveries")
    drivers = spark.read.table("silver_drivers")
    routes = spark.read.table("silver_routes")

    df = (
         deliveries
        .join(drivers, on="driver_id", how="left")   
        .join(     
            routes.select("route_id", "distance_km"),
            on="route_id",
            how="left"
        )
    )

    df = (
        df
        .withColumn(
            "is_delivered",
            F.when(F.col("delivery_status") == "DELIVERED", 1).otherwise(0)
        )
        .withColumn(
            "is_on_time",
            F.when(
                (F.col("delivery_status") == "DELIVERED") &
                (F.col("actual_delivery_time") <= F.col("promised_delivery_time")),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_late",
            F.when(
                (F.col("delivery_status") == "DELIVERED") &
                (F.col("actual_delivery_time") > F.col("promised_delivery_time")),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_failed",
            F.when(F.col("delivery_status") == "FAILED", 1).otherwise(0)
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late") == 1,
                (F.unix_timestamp("actual_delivery_time") -
                 F.unix_timestamp("promised_delivery_time")) / 60
            ).otherwise(0)
        )
    )

    result = df.groupBy(
        "driver_id",
        "driver_name",
        "hub_id",
        "hub_name",
        "experience_years"
    ).agg(
        F.count("*").alias("total_deliveries"),
        F.sum("is_delivered").alias("delivered_deliveries"),
        F.sum("is_on_time").alias("on_time_deliveries"),
        F.sum("is_late").alias("late_deliveries"),
        F.sum("is_failed").alias("failed_deliveries"),
        F.sum("delay_minutes").alias("total_delay_minutes"),
        F.sum("distance_km").alias("total_distance_km")
    )

    return (
        result
        .withColumn(
            "on_time_rate_percentage",
            F.round(
                F.when(
                    F.col("delivered_deliveries") > 0,
                    F.col("on_time_deliveries") /
                    F.col("delivered_deliveries") * 100
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "avg_delay_minutes",
            F.round(
                F.when(
                    F.col("late_deliveries") > 0,
                    F.col("total_delay_minutes") /
                    F.col("late_deliveries")
                ).otherwise(0),
                2
            )
        )
    )


# ==========================================
# GOLD LAYER - VEHICLE PERFORMANCE
# ==========================================

@dp.materialized_view(name="gold_vehicle_performance")
def gold_vehicle_performance():

    deliveries = spark.read.table("silver_deliveries")
    vehicles = spark.read.table("silver_vehicles")

    df = deliveries.join(
        vehicles,
        on="vehicle_id",
        how="left"
    )

    df = (
        df
        .withColumn(
            "is_delivered",
            F.when(F.col("delivery_status") == "DELIVERED", 1).otherwise(0)
        )
        .withColumn(
            "is_on_time",
            F.when(
                (F.col("delivery_status") == "DELIVERED") &
                (F.col("actual_delivery_time") <= F.col("promised_delivery_time")),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_late",
            F.when(
                (F.col("delivery_status") == "DELIVERED") &
                (F.col("actual_delivery_time") > F.col("promised_delivery_time")),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_failed",
            F.when(F.col("delivery_status") == "FAILED", 1).otherwise(0)
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late") == 1,
                (F.unix_timestamp("actual_delivery_time") -
                 F.unix_timestamp("promised_delivery_time")) / 60
            ).otherwise(0)
        )
        .withColumn(
            "load_utilization",
            F.when(
                F.col("capacity_kg") > 0,
                F.col("package_weight_kg") /
                F.col("capacity_kg") * 100
            )
        )
    )

    result = df.groupBy(
        "vehicle_id",
        "registration_number",
        "vehicle_type",
        "hub_id",
        "hub_name",
        "capacity_kg"
    ).agg(
        F.count("*").alias("total_deliveries"),
        F.sum("is_delivered").alias("delivered_deliveries"),
        F.sum("is_on_time").alias("on_time_deliveries"),
        F.sum("is_late").alias("late_deliveries"),
        F.sum("is_failed").alias("failed_deliveries"),
        F.sum(
            F.when(
                (F.col("delay_reason") == "VEHICLE_BREAKDOWN") &
                (F.col("is_late") == 1), 1
            ).otherwise(0)
        ).alias("breakdown_delays"),
        F.sum("delay_minutes").alias("total_delay_minutes"),
        F.sum("package_weight_kg").alias("total_weight_kg"),
        F.avg("load_utilization").alias("avg_load_utilization_percentage")
    )

    return (
        result
        .withColumn(
            "on_time_rate_percentage",
            F.round(
                F.when(
                    F.col("delivered_deliveries") > 0,
                    F.col("on_time_deliveries") /
                    F.col("delivered_deliveries") * 100
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "avg_delay_minutes",
            F.round(
                F.when(
                    F.col("late_deliveries") > 0,
                    F.col("total_delay_minutes") /
                    F.col("late_deliveries")
                ).otherwise(0),
                2
            )
        )
        .withColumn(
            "avg_load_utilization_percentage",
            F.round("avg_load_utilization_percentage", 2)
        )
    )
