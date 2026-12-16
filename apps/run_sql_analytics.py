"""Optional exploratory SQL over the full lake. Never invoked by dashboard refreshes."""

from apps.traffic_bronze import ROOT, session

queries = {
    "total_vehicles_processed": """
        SELECT COUNT(*) AS total_vehicles
        FROM fact_traffic
    """,
    "avg_speed_by_road": """
        SELECT
            f.road_id,
            d.road_name,
            ROUND(AVG(f.speed_int), 2) AS avg_speed
        FROM fact_traffic f
        JOIN dim_road d ON f.road_id = d.road_id
        GROUP BY f.road_id, d.road_name
        ORDER BY avg_speed DESC
    """,
    "most_congested_zones": """
        SELECT
            f.city_zone,
            z.zone_name,
            ROUND(AVG(f.congestion_level), 2) AS avg_congestion
        FROM fact_traffic f
        JOIN dim_zone z ON f.city_zone = z.city_zone
        GROUP BY f.city_zone, z.zone_name
        ORDER BY avg_congestion DESC
    """,
    "vehicle_count_by_zone": """
        SELECT
            city_zone,
            COUNT(*) AS vehicle_count
        FROM fact_traffic
        GROUP BY city_zone
        ORDER BY vehicle_count DESC
    """,
    "peak_hour_traffic": """
        SELECT
            peak_flag,
            COUNT(*) AS traffic_count
        FROM fact_traffic
        GROUP BY peak_flag
        ORDER BY peak_flag
    """,
    "traffic_distribution_by_weather": """
        SELECT
            weather,
            COUNT(*) AS traffic_events
        FROM fact_traffic
        GROUP BY weather
        ORDER BY traffic_events DESC
    """,
    "avg_speed_by_weather": """
        SELECT
            weather,
            ROUND(AVG(speed_int), 2) AS avg_speed
        FROM fact_traffic
        GROUP BY weather
        ORDER BY avg_speed DESC
    """,
    "road_type_analysis": """
        SELECT
            d.road_type,
            ROUND(AVG(f.speed_int), 2) AS avg_speed,
            COUNT(*) AS traffic_volume
        FROM fact_traffic f
        JOIN dim_road d
        ON f.road_id = d.road_id
        GROUP BY d.road_type
    """,
    "high_risk_zone_analysis": """
        SELECT
            z.traffic_risk,
            COUNT(*) AS vehicle_count,
            ROUND(AVG(f.congestion_level), 2) AS avg_congestion
        FROM fact_traffic f
        JOIN dim_zone z
        ON f.city_zone = z.city_zone
        GROUP BY z.traffic_risk
    """,
    "speed_band_distribution": """
        SELECT
            speed_band,
            COUNT(*) AS total_vehicles
        FROM fact_traffic
        GROUP BY speed_band
        ORDER BY total_vehicles DESC
    """,
    "hourly_traffic_analysis": """
        SELECT
            hour,
            COUNT(*) AS vehicle_count
        FROM fact_traffic
        GROUP BY hour
        ORDER BY hour
    """,
    "top_busy_roads": """
        SELECT
            road_id,
            COUNT(*) AS traffic_volume
        FROM fact_traffic
        GROUP BY road_id
        ORDER BY traffic_volume DESC
        LIMIT 5
    """,
    "speed_limit_violations": """
        SELECT
            f.road_id,
            d.speed_limit,
            COUNT(*) AS violations
        FROM fact_traffic f
        JOIN dim_road d
        ON f.road_id = d.road_id
        WHERE f.speed_int > d.speed_limit
        GROUP BY f.road_id, d.speed_limit
        ORDER BY violations DESC
    """,
    "weather_vs_congestion": """
        SELECT
            weather,
            ROUND(AVG(congestion_level), 2) AS avg_congestion
        FROM fact_traffic
        GROUP BY weather
        ORDER BY avg_congestion DESC
    """,
    "zone_category_analysis": """
        SELECT
            z.zone_type,
            COUNT(*) AS traffic_volume,
            ROUND(AVG(f.speed_int), 2) AS avg_speed
        FROM fact_traffic f
        JOIN dim_zone z
        ON f.city_zone = z.city_zone
        GROUP BY z.zone_type
        ORDER BY traffic_volume DESC
    """,
    "congestion_trend_by_hour": """
        WITH hourly AS (
            SELECT
                hour,
                ROUND(AVG(congestion_level), 2) AS avg_congestion,
                COUNT(*) AS traffic_volume
            FROM fact_traffic
            GROUP BY hour
        )
        SELECT
            hour,
            avg_congestion,
            traffic_volume,
            ROUND(
                AVG(avg_congestion) OVER (
                    ORDER BY hour
                    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
                ), 2
            ) AS rolling_3hr_avg_congestion
        FROM hourly
        ORDER BY hour
    """,
    "mode_share_by_zone": """
        SELECT
            f.city_zone,
            z.zone_name,
            f.vehicle_type,
            COUNT(*) AS vehicle_count
        FROM fact_traffic f
        JOIN dim_zone z ON f.city_zone = z.city_zone
        GROUP BY f.city_zone, z.zone_name, f.vehicle_type
        ORDER BY f.city_zone, vehicle_count DESC
    """,
    "directional_flow_by_hour": """
        SELECT
            hour,
            direction,
            COUNT(*) AS traffic_count
        FROM fact_traffic
        GROUP BY hour, direction
        ORDER BY hour, direction
    """,
    "incident_summary": """
        SELECT
            f.city_zone,
            z.zone_name,
            f.incident_flag,
            COUNT(*) AS incident_count,
            ROUND(AVG(f.congestion_level), 2) AS avg_congestion_during
        FROM fact_traffic f
        JOIN dim_zone z ON f.city_zone = z.city_zone
        WHERE f.has_incident = 1
        GROUP BY f.city_zone, z.zone_name, f.incident_flag
        ORDER BY incident_count DESC
    """,
    "zone_geo_snapshot": """
        SELECT
            f.city_zone,
            z.zone_name,
            z.zone_lat,
            z.zone_lon,
            ROUND(AVG(f.congestion_level), 2) AS avg_congestion,
            COUNT(*) AS traffic_volume
        FROM fact_traffic f
        JOIN dim_zone z ON f.city_zone = z.city_zone
        GROUP BY f.city_zone, z.zone_name, z.zone_lat, z.zone_lon
    """,
}


if __name__ == "__main__":
    spark = session()
    for name, projection in {
        "dim_zone": """id city_zone, name zone_name, lat zone_lat, lon zone_lon, zone_type,
          case when zone_type in ('COMMERCIAL','IT_CORRIDOR') then 'HIGH'
          when zone_type='INDUSTRIAL' then 'MEDIUM' else 'LOW' end traffic_risk""",
        "dim_road": "id road_id, name road_name, road_type, speed_limit",
        "fact_traffic": "*, speed speed_int",
    }.items():
        spark.read.format("delta").load(str(ROOT / name)).createOrReplaceTempView(
            "source_table"
        )
        spark.sql(
            "SELECT " + projection + " FROM source_table"
        ).createOrReplaceTempView(name)
    for name, query in queries.items():
        print(name)
        spark.sql(query).show()
