# Apache Airflow Database Migration

Project ini menggunakan Apache Airflow untuk melakukan
otomatisasi migrasi database.

## Technologies

- Apache Airflow 2.10.5
- Docker Desktop
- PostgreSQL
- Microsoft SQL Server
- Python
- GitHub

## Features

1. Migrasi PostgreSQL ke SQL Server
2. Migrasi SQL Server ke SQL Server
3. Migrasi multiple tables
4. ETL automation
5. Scheduled migration
6. Retry mechanism
7. Data validation
8. Database object migration

## Project Structure

- dags/ : Python DAG files
- docker-compose.yaml : Docker configuration
- README.md : Project documentation

## Requirements

- Docker Desktop
- Git
- Python
- Apache Airflow

## Running Apache Airflow

Jalankan melalui PowerShell:

```powershell
docker compose up -d
```

Kemudian buka:

http://localhost:8080

## Testing

1. Login ke Airflow UI.
2. Pilih DAG migrasi.
3. Klik Trigger DAG.
4. Periksa Task Instance.
5. Periksa logs.
6. Validasi data sumber dan target.

## Author

GitHub: mrezzz28