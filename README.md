# E-Commerce Batch Processing Pipeline

Portfolio project for Data Engineering (DLMDSEDE02) at IU Internationale Hochschule.

Batch data architecture that processes e-commerce user behavior data for customer segmentation and ML feature engineering. Runs quarterly, outputs customer segments and product analytics to a PostgreSQL data warehouse, served via REST API.

## What it does

1. **Loader** uploads a Kaggle e-commerce CSV (~42M events) into MinIO object storage
2. **Spark** reads from MinIO, cleans the data, computes RFM-based customer segments, product analytics, and ML feature vectors
3. Results land in **PostgreSQL** tables ready for downstream ML consumption
4. **FastAPI** serves the processed data through REST endpoints
5. **Airflow** provides a DAG for scheduling quarterly runs

Everything runs locally via Docker Compose.

## Setup

**Requirements**: Docker Desktop (8GB+ RAM), Git

```bash
git clone https://github.com/<your-username>/ecommerce-batch-pipeline.git
cd ecommerce-batch-pipeline
cp .env.example .env
```

Edit `.env` — change the passwords at minimum.

Download the dataset from [Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) and place the CSV in `data/`.

```bash
docker compose up -d
```

First run takes 5-10 minutes (image pulls + JAR downloads). The loader uploads the CSV to MinIO, then the Spark job runs automatically.

## Checking the results

```bash
# see if all containers are up
docker compose ps

# check if the batch job finished
docker logs spark-batch

# query the API
curl http://localhost:8000/stats
curl http://localhost:8000/segments?limit=5
curl http://localhost:8000/analytics?category=electronics
curl http://localhost:8000/features?limit=5
```

## Interfaces

| What | URL |
|------|-----|
| MinIO Console | http://localhost:9001 |
| Spark Master UI | http://localhost:4040 |
| Airflow | http://localhost:8082 |
| API Docs | http://localhost:8000/docs |

Airflow credentials are printed in the container logs on first start: `docker logs airflow`

## Project layout

```
ecommerce-batch-pipeline/
├── docker-compose.yml
├── .env.example
├── loader/
│   ├── Dockerfile
│   └── loader.py            # uploads CSV to MinIO
├── spark/
│   ├── Dockerfile            # includes JDBC + S3A JARs
│   └── batch_job.py          # ETL: clean, segment, aggregate
├── api/
│   ├── Dockerfile
│   └── main.py               # REST endpoints
├── airflow/
│   ├── Dockerfile
│   └── dags/
│       └── batch_pipeline_dag.py
├── db/
│   └── init.sql              # schema for output tables
├── data/
│   └── (place CSV here)
└── docs/
    └── architecture_diagram.png
```

## How the batch job works

The Spark job (`batch_job.py`) does three things:

**Customer segments** — groups users by purchase behavior using RFM analysis (recency, frequency, monetary). Labels each user as champion, loyal, recent, at_risk, or dormant based on how recently and how often they bought.

**Product analytics** — aggregates views, cart adds, purchases, and revenue per product. Calculates a conversion rate (purchases / views) for each item.

**ML features** — builds a feature vector per user with recency, frequency, monetary value, average basket size, purchase frequency in days, preferred category/brand, and a price sensitivity label. These are the features an ML model would consume for training.

## API endpoints

| Method | Path | What it returns |
|--------|------|-----------------|
| GET | `/health` | DB connectivity check |
| GET | `/segments` | Customer segments (filterable by rfm segment) |
| GET | `/segments/{user_id}` | Single customer segment |
| GET | `/analytics` | Product analytics (filterable by category) |
| GET | `/features` | ML feature vectors |
| GET | `/features/{user_id}` | Single user features |
| GET | `/stats` | Row counts across all tables |

## Stopping / resetting

```bash
docker compose down        # stop, keep data
docker compose down -v     # stop + delete all data
```

## References

- Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly.
- Marz, N. & Warren, J. (2015). *Big Data: Principles and Best Practices of Scalable Real-Time Data Systems*. Manning.
