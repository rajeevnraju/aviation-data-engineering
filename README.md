# Aviation Data Engineering Project

## Project Overview

An end-to-end data engineering portfolio project for
aviation pricing, flight analytics and aircraft parts analysis
using batch and near-real-time data processing.

## Technology Stack

- Python
- Apache Kafka
- MongoDB
- PostgreSQL
- Apache Spark and PySpark
- Apache Airflow
- Docker and Docker Compose

## Architecture

    CSV / JSON / REST API / Simulated Events
                       |
                 Data Ingestion
                       |
                 Apache Kafka
                       |
                    MongoDB
                       |
                    PySpark
                       |
                Analytics Output

Apache Airflow orchestrates batch processing workflows.

## Key Features

- Batch and streaming data ingestion
- Kafka producers and consumers
- MongoDB document storage
- PySpark data processing
- Spark SQL transformations
- Airflow workflow orchestration
- Docker-based development environment

## Project Structure

- aircraft_parts/ - Aircraft parts analytics
- airflow/ - Airflow workflows
- config/ - Project configuration
- data/ - Sample datasets
- kafka-connect/ - Kafka connector configuration
- scripts/ - Python ingestion scripts
- spark/ - PySpark processing scripts

## Disclaimer

This is a personal learning and portfolio project using
synthetic and sample data.

## Author

Rajeev NarichanRaju
