"""
Swish Food Delivery - Bronze Layer Data Ingestion Case Study

Quick start:
    1. Seed source data:   uv run python source/seed_sources.py
    2. Validate DAGs:      uv run airflow dags list
    3. Test a DAG:         uv run airflow dags test dag_01_locations_full_load 2024-01-07
    4. Run unit tests:     uv run pytest tests/ -v
"""

import subprocess
import sys


def main():
    print("Swish Food Delivery - Bronze Layer Case Study")
    print("=" * 50)
    print()
    print("Available commands:")
    print("  seed     - Populate source data (SQLite, Excel, logs, CSV)")
    print("  validate - Check all DAGs parse correctly")
    print("  test     - Run unit tests")
    print()

    if len(sys.argv) > 1:
        cmd = sys.argv[1]
        if cmd == "seed":
            subprocess.run([sys.executable, "source/seed_sources.py"], check=True)
        elif cmd == "validate":
            subprocess.run([sys.executable, "-m", "airflow", "dags", "list"], check=True)
        elif cmd == "test":
            subprocess.run([sys.executable, "-m", "pytest", "tests/", "-v"], check=True)
        else:
            print(f"Unknown command: {cmd}")
    else:
        print("Usage: python main.py [seed|validate|test]")


if __name__ == "__main__":
    main()
