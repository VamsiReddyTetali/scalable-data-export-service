import time
import requests
import concurrent.futures

BASE_URL = "http://localhost:8080"

def test_health():
    resp = requests.get(f"{BASE_URL}/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"

def test_export_lifecycle():
    resp = requests.post(f"{BASE_URL}/exports/csv?country_code=US&min_ltv=500")
    assert resp.status_code == 202
    data = resp.json()
    export_id = data["exportId"]
    
    while True:
        status_resp = requests.get(f"{BASE_URL}/exports/{export_id}/status")
        status_data = status_resp.json()
        if status_data["status"] == "completed":
            break
        assert status_data["status"] in ["pending", "processing"]
        time.sleep(2)
        
    assert status_data["progress"]["percentage"] == 100
    
    dl_resp = requests.get(f"{BASE_URL}/exports/{export_id}/download", headers={"Range": "bytes=0-1023"})
    assert dl_resp.status_code == 206
    assert int(dl_resp.headers["Content-Length"]) == 1024

def test_cancellation():
    resp = requests.post(f"{BASE_URL}/exports/csv")
    export_id = resp.json()["exportId"]
    time.sleep(1)
    
    del_resp = requests.delete(f"{BASE_URL}/exports/{export_id}")
    assert del_resp.status_code == 204
    
    status_resp = requests.get(f"{BASE_URL}/exports/{export_id}/status")
    assert status_resp.json()["status"] == "cancelled"

def test_concurrency():
    def run_export():
        resp = requests.post(f"{BASE_URL}/exports/csv")
        export_id = resp.json()["exportId"]
        return export_id

    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
        futures = [executor.submit(run_export) for _ in range(3)]
        export_ids = [f.result() for f in futures]
        
    for eid in export_ids:
        requests.delete(f"{BASE_URL}/exports/{eid}")

if __name__ == "__main__":
    test_health()
    test_cancellation()
    test_concurrency()
    print("All immediate tests passed. Full export lifecycle testing skipped in quick suite.")