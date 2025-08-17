# Local Data Reporting Pipeline Demo

This project demonstrates a simple, end-to-end data reporting pipeline running locally using Docker. It extracts data from a transactional database (OLTP), transforms it into a summary table, and makes it available for visualization in a Business Intelligence (BI) tool.

This setup is intended for learning and development purposes.

---

## 🏛️ Architecture

The entire stack is orchestrated by Docker Compose and consists of three main services:

- **PostgreSQL**: Acts as both the source "production" database (`app_db`) and the destination data warehouse. The ETL process creates a summary table (`daily_booking_summary`) within the same database instance.
- **Apache Airflow**: The orchestrator for our ETL pipeline. It runs a single DAG that extracts, transforms, and loads the data.
- **Metabase**: The open-source BI tool used to connect to our data warehouse table and build reports and dashboards.

---

## 🚀 Getting Started

### Prerequisites

- [Docker](https://www.docker.com/products/docker-desktop/) and Docker Compose must be installed on your machine.

### How to Run

1.  **Ensure the project structure is correct:**

    ```
    reporting-project/
    ├── airflow/
    │   ├── dags/
    │   │   └── etl_bookings_to_postgres_dwh.py
    │   └── Dockerfile
    ├── data/
    ├── metabase/
    │   └── Dockerfile
    ├── docker-compose.yml
    └── README.md
    ```

2.  **Build and start all services:**
    Open a terminal in the project's root directory and run:
    ```bash
    docker-compose up --build -d
    ```
    This will build the custom Docker images for Airflow and Metabase and start all containers in the background. It may take a few minutes on the first run.

---

## 📋 How to Use the Pipeline

Once the containers are running, follow these steps to see the pipeline in action.

### 1. Configure and Run the Airflow DAG

- **Access Airflow:** Open your browser to `http://localhost:8080`
- **Login:** Use `airflow` for both the username and password.
- **Create the DB Connection (CRITICAL STEP):** The DAG needs to know how to connect to Postgres.
  - Navigate to **Admin -> Connections**.
  - Click the **`+`** button to add a new connection.
  - Fill in these exact details:
    - **Connection Id:** `postgres_source_db`
    - **Connection Type:** `Postgres`
    - **Host:** `postgres-db`
    - **Schema:** `app_db`
    - **Login:** `user`
    - **Password:** `password`
    - **Port:** `5432`
  - Click **Test**, then **Save**.
- **Run the DAG:** Go to the homepage, find the `etl_bookings_to_postgres_dwh` DAG, and trigger it using the play button.

### 2. Visualize in Metabase

- **Access Metabase:** Open your browser to `http://localhost:3000`
- **Initial Setup:** Complete the initial setup wizard to create your admin user.
- **Connect to Your Data:**
  - When prompted, or by going to **Settings ⚙️ -> Admin Settings -> Databases -> Add database**, choose **PostgreSQL**.
  - Fill in the connection details:
    - **Host:** `postgres-db`
    - **Database Name:** `app_db`
    - **Username:** `user`
    - **Password:** `password`
    - **Port:** `5432`
  - Click **Save**.
- **Create a Report:**
  - Click **+ New -> Question**.
  - Select your PostgreSQL database and choose the `daily_booking_summary` table.
  - You can now visualize the aggregated data and save it to a dashboard!

---

## ⏹️ Stopping the Environment

To stop all the running containers, run the following command in your terminal:

```bash
docker-compose down
```
