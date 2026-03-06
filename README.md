# Scalable Data Export Service

A robust, asynchronous backend service built to handle massive data exports without breaking a sweat (or your server's RAM). This project demonstrates how to stream millions of database rows into a CSV file under strict memory constraints.

## 🧠 The Architecture & Approach

Loading millions of records into memory at once is a recipe for Out-Of-Memory (OOM) crashes. To guarantee the application stays well under its strict 150MB memory limit while processing a 10-million-row dataset (resulting in a ~900MB CSV), I designed the system around three core principles:

1. Database Cursors (`asyncpg`): Instead of fetching all results at once with `SELECT *`, the background job uses a transaction and a database cursor. It fetches data in tiny chunks (1,000 rows at a time).

2. Asynchronous I/O: The application uses FastAPI and `aiofiles`. While the database is fetching the next chunk, or the disk is writing the current one, the main thread is immediately freed up to handle other API requests.

3. Backpressure-Aware Streaming: The `/download` endpoint uses FastAPI's `StreamingResponse`. If a client has a slow internet connection, the stream naturally pauses reading from the file, preventing the server's memory buffers from overflowing.

## 🛠 Tech Stack

• Python 3.11 & FastAPI: High-performance async web framework.
• PostgreSQL 15: Scalable relational database.
• asyncpg: Lightning-fast, asynchronous database driver.
• Docker & Docker Compose: Fully containerized environment with enforced resource limits.

## 🚀 Getting Started

The entire environment is fully containerized. When you spin it up, the database will automatically seed itself with 10 million randomly generated user records.

### 1. Setup Environment

First, create your `.env` file from the provided example:

```bash
# Windows
copy .env.example .env

# macOS/Linux
cp .env.example .env
```

### 2. Boot the Application

Run Docker Compose to build the app and start the database:

```bash
docker-compose up --build -d
```

Note: The initial database seeding of 10 million rows takes about 2-3 minutes. You can monitor the progress with `docker-compose logs -f db`.

### 3. Verify Health

Wait until the database is fully ready, then check if the API is responding:

```bash
curl http://localhost:8080/health
```

## 📡 API Reference

Here is the standard workflow to use the export API:

1. Initiate an Export
Starts a background job. Accepts optional filters (`country_code`, `subscription_tier`, `min_ltv`) and formatting options (`delimiter`, `columns`).

```bash
curl -X POST "http://localhost:8080/exports/csv?country_code=US&min_ltv=500"
```
Returns an `exportId` and a `pending` status.

2. Check Status
Poll this endpoint to get real-time progress (processed rows, total rows, percentage).

```bash
curl "http://localhost:8080/exports/{exportId}/status"
```

3. Download the File
Once the status is `completed`, download your CSV. This endpoint supports resumable downloads (Range requests) and on-the-fly gzip compression (`Accept-Encoding: gzip`).

```bash
curl -O -J "http://localhost:8080/exports/{exportId}/download"
```

4. Cancel an Export
Gracefully stops an active background worker and cleans up any partially written files to save disk space.

```bash
curl -X DELETE "http://localhost:8080/exports/{exportId}"
```

## 🧪 Testing

A Python test suite is included to verify the core requirements, including the complete export lifecycle, job cancellation, and concurrent background processing.

```bash
pip install requests
python tests/test_exports.py
```

### Stress Testing Memory (Optional)

To verify the 150MB memory limit constraint, you can initiate a full 10-million row export and throttle your download speed to force backpressure:

```bash
curl --limit-rate 50k -O -J "http://localhost:8080/exports/{exportId}/download"
```

While this runs, use `docker stats` to watch the `scalable-data-export-service-app-1` container.