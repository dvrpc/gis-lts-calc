"""
Data loading module for GIS LTS Calculation.
Handles downloading and loading data from PennDOT, NJDOT, and model network.
"""
import os
import subprocess
import sys
import requests
import zipfile
import geopandas as gpd
import pandas as pd
from sqlalchemy import create_engine, text
import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT


def get_db_url():
    """Get database URL from environment variables."""
    db_url = os.getenv('DATABASE_URL')
    if not db_url:
        host = os.getenv('POSTGRES_HOST')
        port = os.getenv('POSTGRES_PORT')
        user = os.getenv('POSTGRES_USER')
        password = os.getenv('POSTGRES_PASSWORD')
        db_name = os.getenv('POSTGRES_DB')

        if not password:
            raise ValueError("POSTGRES_PASSWORD must be set in .env file")

        db_url = f"postgresql://{user}:{password}@{host}:{port}/{db_name}"

    return db_url


def setup_database():
    """Create database and enable PostGIS extension if needed."""
    print("\n" + "="*60)
    print("STEP 0: Database Setup")
    print("="*60 + "\n")

    host = os.getenv('POSTGRES_HOST', 'localhost')
    port = os.getenv('POSTGRES_PORT', '5432')
    user = os.getenv('POSTGRES_USER', 'postgres')
    password = os.getenv('POSTGRES_PASSWORD')
    db_name = os.getenv('POSTGRES_DB', 'lts')

    if not password:
        raise ValueError("POSTGRES_PASSWORD must be set in .env file")

    print(f"Connecting to PostgreSQL at {host}:{port}...")

    # Connect to PostgreSQL server (default 'postgres' database)
    conn = psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database='postgres'
    )
    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    cursor = conn.cursor()

    # Check if database exists
    cursor.execute(f"SELECT 1 FROM pg_database WHERE datname = '{db_name}'")
    exists = cursor.fetchone()

    if exists:
        print(f"Database '{db_name}' already exists.")
    else:
        print(f"Creating database '{db_name}'...")
        cursor.execute(f'CREATE DATABASE {db_name}')
        print(f"Database '{db_name}' created successfully.")

    cursor.close()
    conn.close()

    # Connect to the database to enable PostGIS
    conn = psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=db_name
    )
    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    cursor = conn.cursor()

    # Enable PostGIS extension
    print("Enabling PostGIS extension...")
    cursor.execute("CREATE EXTENSION IF NOT EXISTS postgis")

    # Verify PostGIS is installed
    cursor.execute("SELECT PostGIS_version()")
    version = cursor.fetchone()
    print(f"PostGIS version: {version[0]}")

    cursor.close()
    conn.close()

    print("Database setup complete!")


def download_njdot_roads(zip_file="njdot_roads.zip", extract_dir="njdot_roads"):
    """Download NJDOT road network shapefile if not already present."""
    # Check if file already exists
    if os.path.exists(extract_dir) and os.path.exists(os.path.join(extract_dir, "NJ_Roads_shp", "NJ_Roads.shp")):
        print(f"{extract_dir}/NJ_Roads_shp/NJ_Roads.shp already exists. Skipping download.")
        return extract_dir

    url = "https://www.nj.gov/transportation/refdata/gis/zip/NJ_Roads_shp.zip"

    print(f"Downloading NJDOT road network data...")
    print(f"  Source: NJDOT GIS Data")
    print(f"\nDownloading to {zip_file}...")
    print("This may take several minutes...")

    response = requests.get(url, stream=True)
    if response.status_code != 200:
        raise Exception(f"Failed to download NJDOT data: HTTP {response.status_code}")

    # Save to file
    with open(zip_file, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

    print(f"Download complete! Extracting...")

    # Extract the zip file
    os.makedirs(extract_dir, exist_ok=True)
    with zipfile.ZipFile(zip_file, 'r') as zip_ref:
        zip_ref.extractall(extract_dir)

    # Clean up zip file
    os.remove(zip_file)

    print(f"Extraction complete!")
    return extract_dir


def load_njdot_roads(extract_dir="njdot_roads"):
    """Load NJDOT road network shapefile into PostgreSQL, preserving M values."""
    print("\n" + "="*60)
    print("STEP 1B: Loading NJDOT Road Network Data")
    print("="*60 + "\n")

    # Download if not present
    download_njdot_roads(extract_dir=extract_dir)

    shapefile_path = os.path.join(extract_dir, "NJ_Roads_shp", "NJ_Roads.shp")

    if not os.path.exists(shapefile_path):
        print(f"Error: {shapefile_path} not found after download attempt.")
        sys.exit(1)

    # Get database connection details
    host = os.getenv('POSTGRES_HOST')
    port = os.getenv('POSTGRES_PORT')
    user = os.getenv('POSTGRES_USER')
    password = os.getenv('POSTGRES_PASSWORD')
    db_name = os.getenv('POSTGRES_DB')

    # Build PostgreSQL connection string
    pg_conn = f"PG:host={host} port={port} dbname={db_name} user={user} password={password}"

    print(f"Loading shapefile: {shapefile_path}")
    print("Transforming from EPSG:3424 to EPSG:4326 (preserving M values)...")

    # Run ogr2ogr to load shapefile with M values preserved
    cmd = [
        'ogr2ogr',
        '-f', 'PostgreSQL',
        pg_conn,
        shapefile_path,
        '-nln', 'njdot_roads',
        '-lco', 'GEOMETRY_NAME=geom',
        '-lco', 'FID=gid',
        '-lco', 'DIM=XYM',  # Preserve M values
        '-lco', 'PRECISION=NO',  # Don't enforce strict numeric precision
        '-s_srs', 'EPSG:3424',
        '-t_srs', 'EPSG:4326',
        '-overwrite'
    ]

    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        print(f"Error loading shapefile: {result.stderr}")
        sys.exit(1)

    # Get count of loaded records
    db_url = get_db_url()
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM njdot_roads")
    count = cur.fetchone()[0]
    cur.close()
    conn.close()

    print(f"\nNJDOT data successfully loaded!")
    print(f"Total records: {count}")


def load_njdot_speed_data(csv_file="input/Speed.csv"):
    """Load NJDOT speed data from CSV file into PostgreSQL."""
    print("\n" + "="*60)
    print("STEP 1C: Loading NJDOT Speed Data")
    print("="*60 + "\n")

    if not os.path.exists(csv_file):
        print(f"Error: {csv_file} not found!")
        print(f"Please download the speed data from:")
        print(f"  https://njsld.org/NJDOT/SLD/DataBrowser/Speed")
        print(f"  (Click Export, save as CSV to {csv_file})")
        sys.exit(1)

    db_url = get_db_url()

    print(f"Reading CSV file: {csv_file}")

    # Use pandas to read CSV and load to PostgreSQL
    df = pd.read_csv(csv_file)

    print(f"Loaded {len(df)} speed records")
    print(f"Columns: {', '.join(df.columns.tolist())}")

    # Create database engine
    print(f"Connecting to database...")
    engine = create_engine(db_url)

    # Drop table if it exists
    print("Cleaning up existing NJDOT speed data...")
    with engine.connect() as conn:
        conn.execute(text("DROP TABLE IF EXISTS njdot_speed CASCADE"))
        conn.commit()

    # Load data to PostgreSQL
    table_name = "njdot_speed"
    print(f"Loading data to table '{table_name}'...")

    df.to_sql(
        table_name,
        engine,
        if_exists='replace',
        index=False
    )

    print(f"\nNJDOT speed data successfully loaded!")
    print(f"Total records: {len(df)}")


def download_penndot_roads(geojson_file="penndot_roads.geojson"):
    """Download PennDOT speed limit data if not already present."""
    # Check if file already exists
    if os.path.exists(geojson_file):
        print(f"{geojson_file} already exists. Skipping download.")
        return geojson_file

    url = "https://hub.arcgis.com/api/v3/datasets/a934887d51e647d295806cc2d9c02097_0/downloads/data?format=geojson&spatialRefId=4326&where=1%3D1"

    print(f"Downloading PennDOT speed limit data...")
    print(f"  Source: PennDOT ArcGIS Hub")
    print(f"\nDownloading to {geojson_file}...")
    print("This may take several minutes...")

    response = requests.get(url, stream=True)
    if response.status_code != 200:
        raise Exception(f"Failed to download PennDOT data: HTTP {response.status_code}")

    # Save to file
    with open(geojson_file, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

    print(f"Download complete!")
    return geojson_file


def load_penndot_roads(geojson_file="penndot_roads.geojson"):
    """Download (if needed) and load PennDOT speed limit data into PostgreSQL."""
    print("\n" + "="*60)
    print("STEP 1: Loading PennDOT Speed Limit Data")
    print("="*60 + "\n")

    # Download if not present
    download_penndot_roads(geojson_file)

    if not os.path.exists(geojson_file):
        print(f"Error: {geojson_file} not found after download attempt.")
        sys.exit(1)

    db_url = get_db_url()

    print(f"Reading GeoJSON file: {geojson_file}")
    gdf = gpd.read_file(geojson_file)

    print(f"Loaded {len(gdf)} road segments")

    # Create database engine
    print(f"Connecting to database...")
    engine = create_engine(db_url)

    # Drop table if it exists
    print("Cleaning up existing PennDOT data...")
    with engine.connect() as conn:
        conn.execute(text("DROP TABLE IF EXISTS penndot_roads CASCADE"))
        conn.commit()

    # Load data to PostgreSQL
    table_name = "penndot_roads"
    print(f"Loading data to table '{table_name}'...")

    gdf.to_postgis(
        table_name,
        engine,
        if_exists='replace',
        index=False
    )

    print(f"\nPennDOT data successfully loaded!")
    print(f"Total records: {len(gdf)}")


def load_network():
    """Load model network shapefile into PostgreSQL using ogr2ogr."""
    print("\n" + "="*60)
    print("STEP 2: Loading Network Data")
    print("="*60 + "\n")

    # Get shapefile path from environment
    shapefile_base = os.getenv('NETWORK_SHAPEFILE', 'input/bike_network_dec1_2025_link')
    shapefile_path = f"{shapefile_base}.SHP"

    # Try lowercase extension if uppercase doesn't exist
    if not os.path.exists(shapefile_path):
        shapefile_path = f"{shapefile_base}.shp"

    if not os.path.exists(shapefile_path):
        print(f"Error: Shapefile not found at {shapefile_base}.SHP or {shapefile_base}.shp")
        print(f"Please set NETWORK_SHAPEFILE in .env file")
        sys.exit(1)

    # Get database connection details
    host = os.getenv('POSTGRES_HOST')
    port = os.getenv('POSTGRES_PORT')
    user = os.getenv('POSTGRES_USER')
    password = os.getenv('POSTGRES_PASSWORD')
    db_name = os.getenv('POSTGRES_DB')

    # Build PostgreSQL connection string
    pg_conn = f"PG:host={host} port={port} dbname={db_name} user={user} password={password}"

    print(f"Loading shapefile: {shapefile_path}")

    # Run ogr2ogr to load shapefile
    cmd = [
        'ogr2ogr',
        '-f', 'PostgreSQL',
        pg_conn,
        shapefile_path,
        '-nln', 'model_network',
        '-lco', 'GEOMETRY_NAME=geom',
        '-lco', 'FID=gid',
        '-t_srs', 'EPSG:4326',
        '-overwrite'
    ]

    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        print(f"Error loading shapefile: {result.stderr}")
        sys.exit(1)

    # Get count of loaded records
    db_url = get_db_url()
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM model_network")
    count = cur.fetchone()[0]
    cur.close()
    conn.close()

    print(f"\nNetwork successfully loaded!")
    print(f"Total records: {count}")
