"""Illustrative Chennai road segments and zone centroids."""

ROADS = [
    {
        "id": "OMR",
        "name": "Old Mahabalipuram Road",
        "road_type": "ARTERIAL",
        "speed_limit": 80,
    },
    {
        "id": "ECR",
        "name": "East Coast Road",
        "road_type": "ARTERIAL",
        "speed_limit": 70,
    },
    {
        "id": "ANNA_SALAI",
        "name": "Anna Salai",
        "road_type": "ARTERIAL",
        "speed_limit": 60,
    },
    {"id": "GST_ROAD", "name": "GST Road", "road_type": "ARTERIAL", "speed_limit": 70},
    {
        "id": "MOUNT_ROAD",
        "name": "Mount Road",
        "road_type": "ARTERIAL",
        "speed_limit": 50,
    },
    {
        "id": "VELACHERY_MAIN",
        "name": "Velachery Main Road",
        "road_type": "RESIDENTIAL",
        "speed_limit": 40,
    },
    {
        "id": "PORUR_LINK",
        "name": "Porur Link Road",
        "road_type": "RESIDENTIAL",
        "speed_limit": 40,
    },
    {
        "id": "PH_ROAD",
        "name": "Poonamallee High Road",
        "road_type": "ARTERIAL",
        "speed_limit": 60,
    },
]

ZONES = [
    {
        "id": "T_NAGAR",
        "name": "T Nagar",
        "zone_type": "COMMERCIAL",
        "lat": 13.0418,
        "lon": 80.2341,
    },
    {
        "id": "VELACHERY",
        "name": "Velachery",
        "zone_type": "RESIDENTIAL",
        "lat": 12.9756,
        "lon": 80.2207,
    },
    {
        "id": "GUINDY",
        "name": "Guindy",
        "zone_type": "INDUSTRIAL",
        "lat": 13.0067,
        "lon": 80.2206,
    },
    {
        "id": "ADYAR",
        "name": "Adyar",
        "zone_type": "RESIDENTIAL",
        "lat": 13.0012,
        "lon": 80.2565,
    },
    {
        "id": "ANNA_NAGAR",
        "name": "Anna Nagar",
        "zone_type": "RESIDENTIAL",
        "lat": 13.0850,
        "lon": 80.2101,
    },
    {
        "id": "TAMBARAM",
        "name": "Tambaram",
        "zone_type": "SUBURB",
        "lat": 12.9249,
        "lon": 80.1000,
    },
    {
        "id": "PORUR",
        "name": "Porur",
        "zone_type": "SUBURB",
        "lat": 13.0381,
        "lon": 80.1564,
    },
    {
        "id": "PERUNGUDI",
        "name": "Perungudi",
        "zone_type": "IT_CORRIDOR",
        "lat": 12.9698,
        "lon": 80.2422,
    },
]

ROAD_IDS = [r["id"] for r in ROADS]
ZONE_IDS = [z["id"] for z in ZONES]
ROAD_BY_ID = {r["id"]: r for r in ROADS}
ZONE_BY_ID = {z["id"]: z for z in ZONES}

VEHICLE_TYPES = ["CAR", "BIKE", "AUTO", "BUS", "TRUCK"]
VEHICLE_TYPE_WEIGHTS = [0.45, 0.30, 0.12, 0.08, 0.05]

WEATHER = ["CLEAR", "RAIN", "FOG", "STORM"]
WEATHER_WEIGHTS = [0.60, 0.20, 0.12, 0.08]

INCIDENT_TYPES = ["NONE", "ACCIDENT", "ROADWORK", "WATERLOGGING"]

ROAD_ZONES = {
    "OMR": "PERUNGUDI",
    "ECR": "ADYAR",
    "ANNA_SALAI": "T_NAGAR",
    "GST_ROAD": "TAMBARAM",
    "MOUNT_ROAD": "GUINDY",
    "VELACHERY_MAIN": "VELACHERY",
    "PORUR_LINK": "PORUR",
    "PH_ROAD": "ANNA_NAGAR",
}
