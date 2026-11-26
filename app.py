import asyncio
import json
import os
import time
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config
import httpx
import psycopg2
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

app = FastAPI(title="HistoVis Control Panel")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "histovisdb")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres47205!@%")

RABBITMQ_MGMT_URL = os.getenv("RABBITMQ_MGMT_URL", "http://rabbitmq:15672")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "histovis")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "histovis47205!@%")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_PUBLIC_ENDPOINT = os.getenv("MINIO_PUBLIC_ENDPOINT", "http://localhost:9000/histovis-images")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin47205!@%")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "histovis-images")

USER_SERVICE_URL = os.getenv("USER_SERVICE_URL", "http://user-service:8085")
IMAGES_SERVICE_URL = os.getenv("IMAGES_SERVICE_URL", "http://images-service:8086")
ANALYSIS_SERVICE_URL = os.getenv("ANALYSIS_SERVICE_URL", "http://analysis-service:8087")

QWEN_URL = os.getenv("QWEN_URL", "http://consumer-qwen:8000")
STARDIST_URL = os.getenv("STARDIST_URL", "http://consumer-stardist:8001")
TILESERVER_URL = os.getenv("TILESERVER_URL", "http://consumer-tileserver:8002")
FRONTEND_URL = os.getenv("FRONTEND_URL", "http://histovis-app:80")

SEED_EMAIL = os.getenv("SEED_EMAIL", "admin@example.com")
SEED_PASSWORD = os.getenv("SEED_PASSWORD", "changeme")


async def probe_http(name: str, url: str, public_url: str, timeout: float = 4.0) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            r = await client.get(url)
            ms = round((time.perf_counter() - t0) * 1000, 1)
            body: Any = None
            try:
                body = r.json()
            except Exception:
                body = r.text[:200]
            ok = 200 <= r.status_code < 300
            return {
                "name": name,
                "status": "UP" if ok else "DOWN",
                "http_code": r.status_code,
                "latency_ms": ms,
                "public_url": public_url,
                "details": body,
            }
    except Exception as e:
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return {
            "name": name,
            "status": "DOWN",
            "http_code": None,
            "latency_ms": ms,
            "public_url": public_url,
            "error": str(e),
            "details": None,
        }


def check_postgres_sync() -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
            connect_timeout=3,
        )
        cur = conn.cursor()
        cur.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name IN ('user_service', 'images_service', 'analysis_service') ORDER BY schema_name;"
        )
        schemas = [r[0] for r in cur.fetchall()]

        counts: dict[str, Any] = {}
        users_list: list[dict[str, Any]] = []
        images_list: list[dict[str, Any]] = []
        plugins_list: list[dict[str, Any]] = []
        jobs_list: list[dict[str, Any]] = []

        def table_exists(schema: str, table: str) -> bool:
            cur.execute(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema=%s AND table_name=%s);",
                (schema, table),
            )
            return bool(cur.fetchone()[0])

        if table_exists("user_service", "users"):
            cur.execute("SELECT COUNT(*) FROM user_service.users;")
            counts["users"] = cur.fetchone()[0]
            cur.execute(
                "SELECT username, first_name, last_name, is_admin FROM user_service.users ORDER BY is_admin DESC, username ASC;"
            )
            users_list = [
                {"email": r[0], "name": f"{r[1]} {r[2]}", "isAdmin": bool(r[3])}
                for r in cur.fetchall()
            ]

        if table_exists("images_service", "images"):
            cur.execute("SELECT COUNT(*) FROM images_service.images;")
            counts["images"] = cur.fetchone()[0]
            cur.execute(
                "SELECT id::text, title, file_name, public_url, viewable_image_url, preview_image_url, created_by "
                "FROM images_service.images ORDER BY created_at DESC NULLS LAST LIMIT 20;"
            )
            images_list = [
                {
                    "id": r[0],
                    "title": r[1],
                    "fileName": r[2],
                    "publicUrl": r[3],
                    "viewableImageUrl": r[4],
                    "previewImageUrl": r[5],
                    "createdBy": r[6],
                }
                for r in cur.fetchall()
            ]

        if table_exists("analysis_service", "plugins"):
            cur.execute("SELECT COUNT(*) FROM analysis_service.plugins;")
            counts["plugins"] = cur.fetchone()[0]
            cur.execute(
                "SELECT code, name, topic, status FROM analysis_service.plugins ORDER BY code;"
            )
            plugins_list = [
                {"code": r[0], "name": r[1], "topic": r[2], "status": r[3]}
                for r in cur.fetchall()
            ]

        if table_exists("analysis_service", "jobs"):
            cur.execute("SELECT COUNT(*) FROM analysis_service.jobs;")
            counts["jobs"] = cur.fetchone()[0]
            cur.execute(
                "SELECT id::text, plugin_code, status, COALESCE(LEFT(output, 240), ''), username, date::text, completed_date::text "
                "FROM analysis_service.jobs ORDER BY date DESC NULLS LAST LIMIT 10;"
            )
            jobs_list = [
                {
                    "id": r[0],
                    "pluginCode": r[1],
                    "status": r[2],
                    "outputPreview": r[3],
                    "submittedBy": r[4],
                    "createdDate": r[5],
                    "completedDate": r[6],
                }
                for r in cur.fetchall()
            ]

        cur.close()
        conn.close()
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return {
            "status": "UP",
            "latency_ms": ms,
            "schemas": schemas,
            "counts": counts,
            "users": users_list,
            "images": images_list,
            "plugins": plugins_list,
            "jobs": jobs_list,
        }
    except Exception as e:
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return {"status": "DOWN", "latency_ms": ms, "error": str(e), "schemas": [], "counts": {}}


def check_minio_sync() -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        s3 = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
            config=Config(signature_version="s3v4", connect_timeout=3, read_timeout=3),
            region_name="us-east-1",
        )
        buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
        objects = []
        total_bytes = 0
        if MINIO_BUCKET in buckets:
            resp = s3.list_objects_v2(Bucket=MINIO_BUCKET, MaxKeys=50)
            for obj in resp.get("Contents", []):
                total_bytes += obj["Size"]
                objects.append({"key": obj["Key"], "size": obj["Size"]})
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return {
            "status": "UP" if MINIO_BUCKET in buckets else "DEGRADED",
            "latency_ms": ms,
            "buckets": buckets,
            "target_bucket": MINIO_BUCKET,
            "object_count": len(objects),
            "total_mb": round(total_bytes / (1024 * 1024), 2),
            "objects": objects,
            "console_url": "http://localhost:9001",
            "public_endpoint": MINIO_PUBLIC_ENDPOINT,
        }
    except Exception as e:
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return {"status": "DOWN", "latency_ms": ms, "error": str(e)}


async def check_rabbitmq() -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        auth = (RABBITMQ_USER, RABBITMQ_PASSWORD)
        async with httpx.AsyncClient(timeout=4.0, auth=auth) as client:
            ov = await client.get(f"{RABBITMQ_MGMT_URL}/api/overview")
            ov.raise_for_status()
            qs = await client.get(f"{RABBITMQ_MGMT_URL}/api/queues")
            qs.raise_for_status()
            queues = [
                {
                    "name": q["name"],
                    "consumers": q.get("consumers", 0),
                    "messages_ready": q.get("messages_ready", 0),
                    "messages_unacknowledged": q.get("messages_unacknowledged", 0),
                    "state": q.get("state", "unknown"),
                }
                for q in qs.json()
            ]
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return {
            "status": "UP",
            "latency_ms": ms,
            "version": ov.json().get("rabbitmq_version"),
            "queues": queues,
            "management_url": "http://localhost:15672",
        }
    except Exception as e:
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return {"status": "DOWN", "latency_ms": ms, "error": str(e), "queues": []}


@app.get("/api/status")
async def get_status():
    loop = asyncio.get_running_loop()
    pg_task = loop.run_in_executor(None, check_postgres_sync)
    minio_task = loop.run_in_executor(None, check_minio_sync)
    rmq_task = check_rabbitmq()

    user_task = probe_http("user-service", f"{USER_SERVICE_URL}/actuator/health", "http://localhost:8085/actuator/health")
    img_task = probe_http("images-service", f"{IMAGES_SERVICE_URL}/actuator/health", "http://localhost:8086/actuator/health")
    ana_task = probe_http("analysis-service", f"{ANALYSIS_SERVICE_URL}/actuator/health", "http://localhost:8087/actuator/health")

    qwen_task = probe_http("consumer-qwen", f"{QWEN_URL}/health", "http://localhost:8090/health")
    star_task = probe_http("consumer-stardist", f"{STARDIST_URL}/health", "http://localhost:8091/health")
    tile_task = probe_http("consumer-tileserver", f"{TILESERVER_URL}/health", "http://localhost:8092/health")
    app_task = probe_http("histovis-app", f"{FRONTEND_URL}/health", "http://localhost:8100")

    pg, minio, rmq, user_s, img_s, ana_s, qwen_s, star_s, tile_s, app_s = await asyncio.gather(
        pg_task, minio_task, rmq_task, user_task, img_task, ana_task, qwen_task, star_task, tile_task, app_task
    )

    core_up = all(x["status"] == "UP" for x in [pg, minio, rmq, user_s, img_s, ana_s, qwen_s, star_s, tile_s, app_s])
    qwen_ready = bool((qwen_s.get("details") or {}).get("model_ready")) if isinstance(qwen_s.get("details"), dict) else False
    star_ready = bool((star_s.get("details") or {}).get("model_ready")) if isinstance(star_s.get("details"), dict) else False

    if core_up and qwen_ready and star_ready:
        overall = "OPERATIONAL"
    elif core_up:
        overall = "WARMING_UP"
    else:
        overall = "DEGRADED"

    return {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "overall": overall,
        "infrastructure": {"postgres": pg, "rabbitmq": rmq, "minio": minio},
        "backend": {"user_service": user_s, "images_service": img_s, "analysis_service": ana_s},
        "workers": {"consumer_qwen": qwen_s, "consumer_stardist": star_s, "consumer_tileserver": tile_s},
        "frontend": app_s,
    }


@app.post("/api/smoke-test")
async def run_smoke_test():
    steps = []
    async with httpx.AsyncClient(timeout=15.0) as client:
        # 1. Login
        t0 = time.perf_counter()
        r = await client.post(
            f"{USER_SERVICE_URL}/api/auth/login",
            json={"username": SEED_EMAIL, "password": SEED_PASSWORD},
        )
        steps.append({
            "step": f"Login as {SEED_EMAIL}",
            "passed": r.status_code == 200 and "token" in r.json().get("user", {}),
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "detail": f"HTTP {r.status_code}",
        })
        if not steps[-1]["passed"]:
            return {"passed": False, "steps": steps}
        token = r.json()["user"]["token"]
        headers = {"Authorization": f"Bearer {token}"}

        # 2. Search seeded images
        t0 = time.perf_counter()
        r_img = await client.get(f"{IMAGES_SERVICE_URL}/api/images/search", headers=headers)
        imgs = r_img.json().get("images", []) if r_img.status_code == 200 else []
        steps.append({
            "step": "Fetch seeded images from images-service",
            "passed": r_img.status_code == 200 and len(imgs) >= 2,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "detail": f"{len(imgs)} image(s) returned",
        })

        # 3. Verify MinIO image byte streaming
        if imgs:
            sample_url = imgs[0].get("url", "").replace(MINIO_PUBLIC_ENDPOINT, f"{MINIO_ENDPOINT}/{MINIO_BUCKET}")
            t0 = time.perf_counter()
            r_obj = await client.head(sample_url)
            steps.append({
                "step": "Verify anonymous image download from MinIO bucket",
                "passed": r_obj.status_code == 200,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
                "detail": f"HTTP {r_obj.status_code} ({r_obj.headers.get('content-type', 'unknown')})",
            })

        # 4. List registered AI plugins
        t0 = time.perf_counter()
        r_plg = await client.get(f"{ANALYSIS_SERVICE_URL}/api/analysis/plugins", headers=headers)
        plgs = r_plg.json().get("plugins", []) if r_plg.status_code == 200 else []
        steps.append({
            "step": "Verify seeded AI plugins in analysis-service",
            "passed": r_plg.status_code == 200 and len(plgs) >= 3,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "detail": ", ".join(p["code"] for p in plgs),
        })

    return {"passed": all(s["passed"] for s in steps), "steps": steps}


@app.post("/api/test-stardist-job")
async def submit_test_stardist_job():
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.post(
            f"{USER_SERVICE_URL}/api/auth/login",
            json={"username": SEED_EMAIL, "password": SEED_PASSWORD},
        )
        r.raise_for_status()
        token = r.json()["user"]["token"]
        headers = {"Authorization": f"Bearer {token}"}

        r_img = await client.get(f"{IMAGES_SERVICE_URL}/api/images/search", headers=headers)
        r_img.raise_for_status()
        images = r_img.json().get("images", [])
        if not images:
            raise HTTPException(status_code=400, detail="No seeded images available to analyze")

        target = next((i for i in images if "colon" in i.get("title", "").lower()), images[0])
        payload = {
            "pluginCode": "he_nuclei_count",
            "imageId": target["id"],
            "imageUrl": target["url"],
            "args": {
                "prob_thresh": "0.5",
                "nms_thresh": "0.4",
                "region": json.dumps({"x": 0, "y": 0, "width": 512, "height": 512}),
            },
        }
        r_job = await client.post(f"{ANALYSIS_SERVICE_URL}/api/analysis/jobs", headers=headers, json=payload)
        r_job.raise_for_status()
        return {"jobId": r_job.json().get("id"), "imageTitle": target["title"]}


static_dir = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/")
async def index():
    return FileResponse(static_dir / "index.html")
