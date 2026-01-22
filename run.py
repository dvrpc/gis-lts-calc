#!/usr/bin/env python3
"""
Main workflow orchestrator for GIS LTS Calculation.
Coordinates data loading, conflation, and LTS calculation.
"""
import os
import subprocess
import sys
import shutil
from dotenv import load_dotenv
from data_loader import (
    setup_database,
    load_penndot_roads,
    load_njdot_roads,
    load_njdot_speed_data,
    load_network
)

load_dotenv()


def create_njdot_speed_geometries(sql_file="sql/njdot_speed_to_geometry.sql"):
    """Create NJDOT speed geometries materialized view."""
    print("\n" + "="*60)
    print("STEP 3A: Creating NJDOT Speed Geometries")
    print("="*60 + "\n")

    if not os.path.exists(sql_file):
        print(f"Error: {sql_file} not found!")
        sys.exit(1)

    # Get database connection details
    host = os.getenv('POSTGRES_HOST')
    user = os.getenv('POSTGRES_USER')
    db_name = os.getenv('POSTGRES_DB')

    print(f"Running SQL script: {sql_file}")
    print("Mapping NJDOT speed data to geometries using M values...")

    # Run psql to execute the SQL file
    cmd = [
        'psql',
        '-U', user,
        '-h', host,
        '-d', db_name,
        '-f', sql_file,
        '-q'  # Quiet mode
    ]

    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        print(f"Error creating NJDOT speed geometries: {result.stderr}")
        sys.exit(1)

    # Show summary if available
    if result.stdout:
        print(result.stdout)

    print(f"\nNJDOT speed geometries created successfully!")


def run_conflation(sql_file="sql/conflate_speed_data.sql"):
    """Run the conflation SQL script."""
    print("\n" + "="*60)
    print("STEP 3B: Running Speed Data Conflation")
    print("="*60 + "\n")

    if not os.path.exists(sql_file):
        print(f"Error: {sql_file} not found!")
        sys.exit(1)

    # Get database connection details
    host = os.getenv('POSTGRES_HOST')
    user = os.getenv('POSTGRES_USER')
    db_name = os.getenv('POSTGRES_DB')

    print(f"Running SQL script: {sql_file}")
    print("Conflating NJDOT and PennDOT speed data to model network...")
    print("This may take several minutes...")

    # Run psql to execute the SQL file
    cmd = [
        'psql',
        '-U', user,
        '-h', host,
        '-d', db_name,
        '-f', sql_file,
        '-q'  # Quiet mode - only show result tables
    ]

    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        print(f"Error running conflation: {result.stderr}")
        sys.exit(1)

    # Show summary if available
    if result.stdout:
        print(result.stdout)

    print(f"\nConflation completed successfully!")


def calculate_lts(sql_file="sql/calculate_lts.sql"):
    """Calculate Level of Traffic Stress."""
    print("\n" + "="*60)
    print("STEP 4: Calculating Level of Traffic Stress (LTS)")
    print("="*60 + "\n")

    if not os.path.exists(sql_file):
        print(f"Error: {sql_file} not found!")
        sys.exit(1)

    # Get database connection details
    host = os.getenv('POSTGRES_HOST')
    user = os.getenv('POSTGRES_USER')
    db_name = os.getenv('POSTGRES_DB')

    print(f"Running SQL script: {sql_file}")
    print("This may take a minute...")

    # Run psql to execute the SQL file
    cmd = [
        'psql',
        '-U', user,
        '-h', host,
        '-d', db_name,
        '-f', sql_file,
        '-q'  # Quiet mode
    ]

    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        print(f"Error running LTS calculation: {result.stderr}")
        sys.exit(1)

    # Show summary
    if result.stdout:
        lines = result.stdout.strip().split('\n')
        # Find and print the summary tables
        in_summary = False
        for line in lines:
            if 'LTS Calculation Summary' in line or in_summary:
                in_summary = True
                print(line)

    print(f"\nLTS calculation completed successfully!")


def cleanup_large_files():
    """Remove large temporary files after data is loaded."""
    print("\n" + "="*60)
    print("STEP 5: Cleanup")
    print("="*60 + "\n")

    files_to_remove = ["penndot_roads.geojson"]
    dirs_to_remove = ["njdot_roads"]

    for geojson_file in files_to_remove:
        if os.path.exists(geojson_file):
            file_size = os.path.getsize(geojson_file) / (1024**3)  # Convert to GB
            print(f"Removing {geojson_file} ({file_size:.2f} GB)...")
            os.remove(geojson_file)
            print("File removed successfully!")
        else:
            print(f"{geojson_file} not found, skipping.")

    for dir_path in dirs_to_remove:
        if os.path.exists(dir_path):
            print(f"Removing directory {dir_path}...")
            shutil.rmtree(dir_path)
            print("Directory removed successfully!")
        else:
            print(f"{dir_path} not found, skipping.")


def main():
    """Run the complete workflow."""
    print("\n" + "="*60)
    print("GIS LTS Calculation - Complete Workflow")
    print("="*60)

    try:
        # setup_database()

        # load_penndot_roads()

        # load_njdot_roads()

        # load_njdot_speed_data()

        # load_network()

        # create_njdot_speed_geometries()

        # run_conflation()

        calculate_lts()

        cleanup_large_files()

        print("\n" + "="*60)
        print("ALL STEPS COMPLETE!")
        print("="*60)
        print("\nYour data is ready:")
        print("  - model_network table: model network from shapefile")
        print("  - penndot_roads table: PennDOT speed limit data")
        print("  - njdot_roads table: NJDOT road network (with M values)")
        print("  - njdot_speed table: NJDOT speed data (SRI + milepost)")
        print("  - output.model_network_with_speed: model network with speed data")
        print("  - output.model_network_with_lts: final table with LTS scores")
        print("\nQuery output.model_network_with_lts to access the final results.")

    except Exception as e:
        print(f"\nError: {e}")
        sys.exit(1)

if __name__ == '__main__':
    main()
