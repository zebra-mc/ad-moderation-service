import argparse
import json
import time
from urllib.request import Request, urlopen
from uuid import uuid4

from scripts.load_test import ROOT, replace_section

API = "http://127.0.0.1:8000"


def find_logs(process, trace):
    path = ROOT / "logs" / f"{process}.jsonl"
    if not path.exists():
        return []
    lines = []
    with path.open(encoding="utf-8") as file:
        for line in file:
            if trace not in line:
                continue
            try:
                if json.loads(line).get("trace_id") == trace:
                    lines.append(line.strip())
            except ValueError:
                continue  # Файл еще может дописываться.
    return lines


def run(item_id):
    trace = str(uuid4())
    request = Request(f"{API}/async_predict", data=json.dumps({"item_id": item_id}).encode(),
                      headers={"Content-Type": "application/json", "X-Request-ID": trace}, method="POST")
    with urlopen(request, timeout=5) as response:
        if response.status != 202 or response.headers.get("X-Request-ID") != trace:
            raise RuntimeError("Unexpected async_predict response")
        task = json.load(response)
    task_id = task["task_id"]
    print(f"X-Request-ID: {trace}  task_id: {task_id}")
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        with urlopen(f"{API}/moderation_result/{task_id}", timeout=5) as response:
            result = json.load(response)
        if result["status"] == "failed":
            raise RuntimeError(f"Task failed: {result}")
        if result["status"] == "completed":
            logs = {p: find_logs(p, trace) for p in ("api", "relay", "worker")}
            if (all(logs.values()) and any("created, event" in line for line in logs["api"])
                    and any("POST /async_predict -> 202" in line for line in logs["api"])
                    and any("sent to" in line for line in logs["relay"])
                    and any(" completed" in line for line in logs["worker"])
                    and any("Committed " in line for line in logs["worker"])):
                break
        time.sleep(0.5)
    else:
        raise RuntimeError(f"Trace {trace}: task or logs are incomplete. Check all three processes")
    save_trace(trace, item_id, task, result, logs)


def save_trace(trace, item_id, task, result, logs):
    lines = ["Этот запрос можно повторить в PowerShell", "", "```powershell",
             f'$trace = "{trace}"',
             f'Invoke-RestMethod -Method Post "{API}/async_predict" `',
             '    -Headers @{"X-Request-ID"=$trace} -ContentType "application/json" `',
             f'    -Body \'{{"item_id":{item_id}}}\'', "```", "",
             f"HTTP 202, `X-Request-ID: {trace}`.", "", "```json", json.dumps(task), "```", "",
             "Результат модерации", "", "```json", json.dumps(result, ensure_ascii=False), "```", "",
             "Поиск по ID", "", "```powershell",
             "Select-String -Path logs/api.jsonl,logs/relay.jsonl,logs/worker.jsonl -SimpleMatch -Pattern $trace", "```", "",
             "Записи API, relay и воркера", "", "```jsonl"]
    for p in ("api", "relay", "worker"):
        lines.extend(logs[p])
    lines += ["```"]
    replace_section(ROOT / "README.md", "hw6-trace-evidence", "\n".join(lines))
    print("Updated trace evidence in README.md")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--item-id", type=int)
    args = parser.parse_args()
    item_id = args.item_id
    if item_id is None:
        item_id = int(json.loads((ROOT / "load/item_ids.json").read_text(encoding="utf-8"))[0])
    if item_id <= 0:
        parser.error("item-id must be positive")
    run(item_id)


if __name__ == "__main__":
    main()
