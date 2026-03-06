import asyncio
import csv
import gzip
import io
import os
import uuid
from datetime import datetime, timezone
from typing import Dict, Any

import aiofiles
import asyncpg
from fastapi import FastAPI, BackgroundTasks, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel

app = FastAPI()

EXPORT_STORAGE_PATH = os.getenv("EXPORT_STORAGE_PATH", "/app/exports")
DATABASE_URL = os.getenv("DATABASE_URL")

jobs_state: Dict[str, Dict[str, Any]] = {}
job_tasks: Dict[str, asyncio.Task] = {}
db_pool = None

@app.on_event("startup")
async def startup():
    global db_pool
    while True:
        try:
            db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
            break
        except Exception:
            await asyncio.sleep(5)

@app.on_event("shutdown")
async def shutdown():
    if db_pool:
        await db_pool.close()

class ExportRequest(BaseModel):
    pass

async def process_export(export_id: str, filters: dict, options: dict):
    filepath = os.path.join(EXPORT_STORAGE_PATH, f"export_{export_id}.csv")
    delimiter = options.get("delimiter", ",")
    quotechar = options.get("quoteChar", '"')
    columns_param = options.get("columns")
    
    selected_columns = "*"
    if columns_param:
        selected_columns = ", ".join([f'"{col.strip()}"' for col in columns_param.split(",")])

    where_clauses = []
    params = []
    
    if filters.get("country_code"):
        params.append(filters["country_code"])
        where_clauses.append(f"country_code = ${len(params)}")
        
    if filters.get("subscription_tier"):
        params.append(filters["subscription_tier"])
        where_clauses.append(f"subscription_tier = ${len(params)}")
        
    if filters.get("min_ltv"):
        params.append(float(filters["min_ltv"]))
        where_clauses.append(f"lifetime_value >= ${len(params)}")

    where_sql = " AND ".join(where_clauses)
    if where_sql:
        where_sql = "WHERE " + where_sql

    count_query = f"SELECT COUNT(*) FROM users {where_sql}"
    data_query = f"SELECT {selected_columns} FROM users {where_sql}"

    try:
        async with db_pool.acquire() as connection:
            total_rows = await connection.fetchval(count_query, *params)
            jobs_state[export_id]["progress"]["totalRows"] = total_rows
            jobs_state[export_id]["status"] = "processing"

            async with connection.transaction():
                cursor = await connection.cursor(data_query, *params)
                
                async with aiofiles.open(filepath, mode="w", encoding="utf-8") as f:
                    processed = 0
                    first_batch = True
                    
                    while True:
                        records = await cursor.fetch(1000)
                        if not records:
                            break
                            
                        mem_file = io.StringIO()
                        writer = csv.writer(mem_file, delimiter=delimiter, quotechar=quotechar)
                        
                        if first_batch and records:
                            writer.writerow(records[0].keys())
                            first_batch = False
                            
                        for record in records:
                            writer.writerow(record.values())
                            
                        await f.write(mem_file.getvalue())
                        processed += len(records)
                        
                        jobs_state[export_id]["progress"]["processedRows"] = processed
                        if total_rows > 0:
                            jobs_state[export_id]["progress"]["percentage"] = round((processed / total_rows) * 100)
                            
                        await asyncio.sleep(0.001)

            jobs_state[export_id]["status"] = "completed"
            jobs_state[export_id]["completedAt"] = datetime.now(timezone.utc).isoformat()
            
    except asyncio.CancelledError:
        jobs_state[export_id]["status"] = "cancelled"
        if os.path.exists(filepath):
            os.remove(filepath)
    except Exception as e:
        jobs_state[export_id]["status"] = "failed"
        jobs_state[export_id]["error"] = str(e)
        if os.path.exists(filepath):
            os.remove(filepath)

@app.post("/exports/csv")
async def initiate_export(request: Request, background_tasks: BackgroundTasks):
    export_id = str(uuid.uuid4())
    params = dict(request.query_params)
    
    filters = {
        "country_code": params.get("country_code"),
        "subscription_tier": params.get("subscription_tier"),
        "min_ltv": params.get("min_ltv")
    }
    
    options = {
        "columns": params.get("columns"),
        "delimiter": params.get("delimiter", ","),
        "quoteChar": params.get("quoteChar", '"')
    }

    jobs_state[export_id] = {
        "exportId": export_id,
        "status": "pending",
        "progress": {
            "totalRows": 0,
            "processedRows": 0,
            "percentage": 0
        },
        "error": None,
        "createdAt": datetime.now(timezone.utc).isoformat(),
        "completedAt": None
    }

    task = asyncio.create_task(process_export(export_id, filters, options))
    job_tasks[export_id] = task

    return JSONResponse(status_code=202, content={"exportId": export_id, "status": "pending"})

@app.get("/exports/{export_id}/status")
async def get_status(export_id: str):
    if export_id not in jobs_state:
        raise HTTPException(status_code=404, detail="Export not found")
    return jobs_state[export_id]

@app.delete("/exports/{export_id}")
async def cancel_export(export_id: str):
    if export_id not in job_tasks:
        raise HTTPException(status_code=404, detail="Export not found")
        
    task = job_tasks[export_id]
    if not task.done():
        task.cancel()
        
    filepath = os.path.join(EXPORT_STORAGE_PATH, f"export_{export_id}.csv")
    if os.path.exists(filepath):
        try:
            os.remove(filepath)
        except OSError:
            pass
            
    jobs_state[export_id]["status"] = "cancelled"
    return Response(status_code=204)

@app.get("/exports/{export_id}/download")
async def download_export(export_id: str, request: Request):
    if export_id not in jobs_state:
        raise HTTPException(status_code=404, detail="Export not found")
        
    if jobs_state[export_id]["status"] != "completed":
        raise HTTPException(status_code=425, detail="Export not ready")
        
    filepath = os.path.join(EXPORT_STORAGE_PATH, f"export_{export_id}.csv")
    if not os.path.exists(filepath):
        raise HTTPException(status_code=404, detail="File not found")

    file_size = os.path.getsize(filepath)
    accept_encoding = request.headers.get("Accept-Encoding", "")
    range_header = request.headers.get("Range")

    if "gzip" in accept_encoding:
        async def gzip_generator():
            async with aiofiles.open(filepath, mode="rb") as f:
                compressor = gzip.compressobj()
                while True:
                    chunk = await f.read(65536)
                    if not chunk:
                        break
                    yield compressor.compress(chunk)
                yield compressor.flush()

        headers = {
            "Content-Disposition": f'attachment; filename="export_{export_id}.csv.gz"',
            "Content-Encoding": "gzip",
            "Content-Type": "text/csv"
        }
        return StreamingResponse(gzip_generator(), headers=headers)

    if range_header:
        start_str, end_str = range_header.replace("bytes=", "").split("-")
        start = int(start_str)
        end = int(end_str) if end_str else file_size - 1
        length = end - start + 1

        async def range_generator():
            async with aiofiles.open(filepath, mode="rb") as f:
                await f.seek(start)
                remaining = length
                while remaining > 0:
                    chunk_size = min(65536, remaining)
                    chunk = await f.read(chunk_size)
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    yield chunk

        headers = {
            "Content-Disposition": f'attachment; filename="export_{export_id}.csv"',
            "Content-Type": "text/csv",
            "Accept-Ranges": "bytes",
            "Content-Range": f"bytes {start}-{end}/{file_size}",
            "Content-Length": str(length)
        }
        return StreamingResponse(range_generator(), status_code=206, headers=headers)

    async def file_generator():
        async with aiofiles.open(filepath, mode="rb") as f:
            while True:
                chunk = await f.read(65536)
                if not chunk:
                    break
                yield chunk

    headers = {
        "Content-Disposition": f'attachment; filename="export_{export_id}.csv"',
        "Content-Type": "text/csv",
        "Accept-Ranges": "bytes",
        "Content-Length": str(file_size)
    }
    return StreamingResponse(file_generator(), headers=headers)

@app.get("/health")
async def health_check():
    return {"status": "ok"}