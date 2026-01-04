import json
import threading
import time
import uuid
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, Optional, List

import numpy as np
from flask import Flask, jsonify, request, render_template
from pymongo import MongoClient, DESCENDING
from bson import ObjectId
import paho.mqtt.client as mqtt
from scipy.signal import butter, filtfilt

# ================== TIMEZONE (VIETNAM) ==================
VN_TZ = timezone(timedelta(hours=7))


def now_vn() -> datetime:
    """Vietnam local time (UTC+7) with tzinfo."""
    return datetime.now(VN_TZ)


def iso(dt: Optional[datetime]) -> Optional[str]:
    """
    Return ISO string always in Vietnam timezone (+07:00).
    If datetime is naive (no tzinfo), treat as UTC then convert to VN.
    """
    if not dt:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(VN_TZ).isoformat()


# ================== CONFIG ==================
MQTT_BROKER = "broker.emqx.io"
MQTT_PORT = 1883
MQTT_TOPIC = "bridge/json/batch"

MONGO_URI = (
    "mongodb+srv://cuongvietnguyen189:vietcuong1809"
    "@nguyenvietcuong.t83pqqy.mongodb.net/?appName=nguyenvietcuong"
)

DB_NAME = "adxl345"
COLLECTION_NAME = "measurements"

TARGET_SAMPLES = 2000

INACTIVITY_TIMEOUT_MIN = 0.5
INACTIVITY_TIMEOUT_SEC = INACTIVITY_TIMEOUT_MIN * 60
WATCH_INTERVAL_SEC = 2

# FFT defaults
DEFAULT_FS = 200.0
DEFAULT_LOWCUT = 0.5
DEFAULT_HIGHCUT = 80.0
DEFAULT_FILTER_ORDER = 4

# ADXL345: 3.9 mg/LSB -> m/s²
LSB_TO_MS2 = 0.0039 * 9.80665

# ================== FLASK ==================
app = Flask(__name__)  # templates/ auto-detected

# ================== MONGO ==================
mongo = MongoClient(MONGO_URI)
db = mongo[DB_NAME]
col = db[COLLECTION_NAME]
print("✓ Mongo connected")

# optional index for history & status faster
try:
    col.create_index([("created_at", DESCENDING)])
    col.create_index([("node_id", 1), ("created_at", DESCENDING)])
except Exception as e:
    print("⚠️ Mongo index warning:", e)

# ================== STATE ==================
lock = threading.Lock()
state: Dict[str, Dict[str, Any]] = {}


# ================== STATE HELPERS ==================
def _ensure_node(node_id: str) -> None:
    if node_id not in state:
        state[node_id] = {
            "created_at": now_vn(),
            "last_msg_ts": time.time(),
            "samples": [],
            "last_flush_at": None,
            "last_flush_reason": None,
            "last_flush_count": 0,
        }


def _reset_node(node_id: str) -> None:
    prev = state.get(node_id, {})
    state[node_id] = {
        "created_at": now_vn(),
        "last_msg_ts": time.time(),
        "samples": [],
        "last_flush_at": prev.get("last_flush_at"),
        "last_flush_reason": prev.get("last_flush_reason"),
        "last_flush_count": prev.get("last_flush_count", 0),
    }


def _flush(node_id: str, reason: str) -> None:
    st = state.get(node_id)
    if not st or not st.get("samples"):
        _reset_node(node_id)
        return

    doc = {
        "node_id": node_id,
        "created_at": st["created_at"],     # VN timezone
        "closed_at": now_vn(),              # VN timezone
        "sample_count": len(st["samples"]),
        "samples": st["samples"],
        "closed_reason": reason,  # full | timeout
    }

    col.insert_one(doc)
    print(f"✓ Mongo saved | node={node_id} samples={len(st['samples'])} reason={reason}")

    # keep short status trail in RAM
    st["last_flush_at"] = doc["closed_at"]
    st["last_flush_reason"] = reason
    st["last_flush_count"] = doc["sample_count"]

    _reset_node(node_id)


# ================== MQTT CALLBACKS ==================
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("✓ MQTT connected")
        client.subscribe(MQTT_TOPIC, qos=0)
        print(f"✓ Subscribed: {MQTT_TOPIC}")
    else:
        print(f"✗ MQTT connect failed rc={rc}")


def on_disconnect(client, userdata, rc):
    print(f"⚠️ MQTT disconnected rc={rc}")


def on_message(client, userdata, msg):
    try:
        payload = msg.payload.decode("utf-8", errors="replace")
        data = json.loads(payload)

        node_id = data.get("node_id", "unknown")
        samples = data.get("samples", [])

        if not isinstance(samples, list) or not samples:
            return

        with lock:
            _ensure_node(node_id)
            st = state[node_id]
            st["last_msg_ts"] = time.time()

            for s in samples:
                if len(st["samples"]) >= TARGET_SAMPLES:
                    break

                st["samples"].append(
                    {
                        "x": s.get("x"),
                        "y": s.get("y"),
                        "z": s.get("z"),
                    }
                )

            if len(st["samples"]) >= TARGET_SAMPLES:
                _flush(node_id, reason="full")

    except Exception as e:
        print("✗ MQTT message error:", e)


# ================== MQTT WORKER ==================
def mqtt_worker():
    client_id = f"flask-mongo-batch-{uuid.uuid4()}"
    client = mqtt.Client(client_id=client_id)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)

    print(f"✓ MQTT client started client_id={client_id}")
    client.loop_forever()


# ================== TIMEOUT WATCHER ==================
def timeout_watcher():
    while True:
        time.sleep(WATCH_INTERVAL_SEC)
        now = time.time()

        with lock:
            for node_id, st in list(state.items()):
                if not st.get("samples"):
                    continue

                idle = now - st.get("last_msg_ts", now)
                if idle >= INACTIVITY_TIMEOUT_SEC:
                    _flush(node_id, reason="timeout")


# ================== DSP / FFT HELPERS ==================
def butter_bandpass(
    data: np.ndarray,
    lowcut: float,
    highcut: float,
    fs: float,
    order: int = 4
) -> np.ndarray:
    nyq = 0.5 * fs
    low = lowcut / nyq
    high = highcut / nyq

    low = max(low, 1e-6)
    high = min(high, 0.999999)
    if low >= high:
        raise ValueError("Invalid bandpass: lowcut must be < highcut and within (0, fs/2).")

    b, a = butter(order, [low, high], btype="band")
    return filtfilt(b, a, data)


def load_latest_doc(node_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
    q = {}
    if node_id:
        q["node_id"] = node_id
    return col.find_one(q, sort=[("created_at", -1)])


def load_doc_by_id(doc_id: str) -> Optional[Dict[str, Any]]:
    try:
        oid = ObjectId(doc_id)
    except Exception:
        return None
    return col.find_one({"_id": oid})


def _axis_series(samples: List[Dict[str, Any]], axis: str) -> np.ndarray:
    out = []
    for s in samples:
        v = s.get(axis, 0)
        if v is None:
            v = 0
        try:
            out.append(float(v))
        except Exception:
            out.append(0.0)
    return np.array(out, dtype=float)


def compute_fft_from_doc(
    doc: Dict[str, Any],
    axis: str = "z",
    fs: float = DEFAULT_FS,
    lowcut: float = DEFAULT_LOWCUT,
    highcut: float = DEFAULT_HIGHCUT,
    order: int = DEFAULT_FILTER_ORDER,
    xlim_hz: float = 50.0,
    peak_ratio: float = 0.1,
) -> Dict[str, Any]:
    samples = doc.get("samples", [])
    if not samples:
        raise ValueError("Document has no samples.")

    raw = _axis_series(samples, axis=axis)
    acc = raw * LSB_TO_MS2

    # filter
    filt = butter_bandpass(acc, lowcut, highcut, fs, order=order)

    # time axis
    n = len(filt)
    t = np.arange(n) / fs

    # FFT
    sig = filt - np.mean(filt)
    Y = np.fft.fft(sig)
    P2 = np.abs(Y) / n
    P1 = P2[: n // 2 + 1].copy()
    if len(P1) > 2:
        P1[1:-1] *= 2
    f = fs * np.arange(0, n // 2 + 1) / n

    # limit freq
    mask = f <= float(xlim_hz)
    f_out = f[mask]
    P_out = P1[mask]

        # peaks (FIX: pick peaks by amplitude, not by frequency order)
    peaks = []
    if P_out.size > 0:
        thr = float(peak_ratio) * float(P_out.max())
        idx = np.where(P_out > thr)[0]

        if idx.size > 0:
            # sort indices by amplitude DESC
            idx_sorted = idx[np.argsort(P_out[idx])[::-1]]

            for i in idx_sorted[:10]:
                peaks.append({"freq_hz": float(f_out[i]), "amp_ms2": float(P_out[i])})


    return {
        "meta": {
            "id": str(doc.get("_id")) if doc.get("_id") else None,
            "node_id": doc.get("node_id"),
            "created_at": iso(doc.get("created_at")),
            "closed_at": iso(doc.get("closed_at")),
            "sample_count": doc.get("sample_count"),
            "closed_reason": doc.get("closed_reason"),
        },
        "params": {
            "axis": axis,
            "fs": fs,
            "lowcut": lowcut,
            "highcut": highcut,
            "order": order,
            "xlim_hz": xlim_hz,
            "peak_ratio": peak_ratio,
        },
        "time": {
            "t": t.tolist(),
            "raw_ms2": acc.tolist(),
            "filtered_ms2": filt.tolist(),
        },
        "fft": {
            "freq_hz": f_out.tolist(),
            "amp_ms2": P_out.tolist(),
            "freq_resolution_hz": float(fs / n),
            "amp_min": float(P_out.min()) if P_out.size else None,
            "amp_max": float(P_out.max()) if P_out.size else None,
            "peaks": peaks,
        },
    }


# ================== FLASK ROUTES ==================
@app.get("/")
def home():
    return jsonify(
        {
            "status": "running",
            "timezone": "Asia/Ho_Chi_Minh (UTC+7)",
            "topic": MQTT_TOPIC,
            "target_samples": TARGET_SAMPLES,
            "inactivity_timeout_min": INACTIVITY_TIMEOUT_MIN,
            "api": {
                "dashboard": "/dashboard",
                "stats": "/stats",
                "latest_fft": "/fft/latest",
                "history": "/fft/history",
                "by_id": "/fft/by_id",
                "mongo_status": "/mongo/status",
            },
        }
    )


@app.get("/dashboard")
def dashboard():
    return render_template("dashboard.html")


@app.get("/stats")
def stats():
    with lock:
        now = time.time()
        out = {}
        for node_id, st in state.items():
            out[node_id] = {
                "buffered_samples": len(st.get("samples", [])),
                "created_at": iso(st.get("created_at")),
                "idle_seconds": int(now - st.get("last_msg_ts", now)),
                "last_flush_at": iso(st.get("last_flush_at")),
                "last_flush_reason": st.get("last_flush_reason"),
                "last_flush_count": st.get("last_flush_count", 0),
            }
    return jsonify(out)


@app.get("/fft/latest")
def fft_latest():
    try:
        node_id = request.args.get("node_id")
        axis = request.args.get("axis", "z")

        fs = float(request.args.get("fs", DEFAULT_FS))
        lowcut = float(request.args.get("lowcut", DEFAULT_LOWCUT))
        highcut = float(request.args.get("highcut", DEFAULT_HIGHCUT))
        order = int(request.args.get("order", DEFAULT_FILTER_ORDER))
        xlim = float(request.args.get("xlim", 50.0))
        peak_ratio = float(request.args.get("peak_ratio", 0.1))

        doc = load_latest_doc(node_id=node_id)
        if not doc:
            return jsonify({"error": "No document found"}), 404

        result = compute_fft_from_doc(
            doc,
            axis=axis,
            fs=fs,
            lowcut=lowcut,
            highcut=highcut,
            order=order,
            xlim_hz=xlim,
            peak_ratio=peak_ratio,
        )
        return jsonify(result)

    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.get("/fft/history")
def fft_history():
    """
    Return a list of recent flushed batches saved in MongoDB.
    Query:
      - limit (default 50, max 200)
      - node_id (optional)
    """
    try:
        limit = int(request.args.get("limit", "50"))
        limit = max(1, min(limit, 200))
        node_id = request.args.get("node_id")

        q: Dict[str, Any] = {}
        if node_id:
            q["node_id"] = node_id

        cur = col.find(
            q,
            projection={
                "node_id": 1,
                "created_at": 1,
                "closed_at": 1,
                "sample_count": 1,
                "closed_reason": 1,
            },
        ).sort("created_at", -1).limit(limit)

        out = []
        for d in cur:
            out.append(
                {
                    "id": str(d.get("_id")),
                    "node_id": d.get("node_id"),
                    "created_at": iso(d.get("created_at")),
                    "closed_at": iso(d.get("closed_at")),
                    "sample_count": d.get("sample_count"),
                    "closed_reason": d.get("closed_reason"),
                }
            )
        return jsonify(out)

    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.get("/fft/by_id")
def fft_by_id():
    """
    Compute FFT for a specific Mongo document by _id.
    Query:
      - id (required): Mongo ObjectId string
      - axis, fs, lowcut, highcut, order, xlim, peak_ratio (optional)
    """
    try:
        doc_id = request.args.get("id")
        if not doc_id:
            return jsonify({"error": "Missing query param: id"}), 400

        axis = request.args.get("axis", "z")
        fs = float(request.args.get("fs", DEFAULT_FS))
        lowcut = float(request.args.get("lowcut", DEFAULT_LOWCUT))
        highcut = float(request.args.get("highcut", DEFAULT_HIGHCUT))
        order = int(request.args.get("order", DEFAULT_FILTER_ORDER))
        xlim = float(request.args.get("xlim", 50.0))
        peak_ratio = float(request.args.get("peak_ratio", 0.1))

        doc = load_doc_by_id(doc_id)
        if not doc:
            return jsonify({"error": "Document not found"}), 404

        result = compute_fft_from_doc(
            doc,
            axis=axis,
            fs=fs,
            lowcut=lowcut,
            highcut=highcut,
            order=order,
            xlim_hz=xlim,
            peak_ratio=peak_ratio,
        )
        return jsonify(result)

    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.get("/mongo/status")
def mongo_status():
    """
    Mongo summary:
      - total_batches
      - last_batch metadata
      - counts by reason
      - counts by node (top20)
    """
    try:
        total = col.estimated_document_count()

        last = col.find_one(
            {},
            projection={
                "node_id": 1,
                "created_at": 1,
                "closed_at": 1,
                "sample_count": 1,
                "closed_reason": 1,
            },
            sort=[("created_at", -1)],
        )

        # by reason
        pipeline_reason = [
            {"$group": {"_id": "$closed_reason", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
        ]
        by_reason: Dict[str, int] = {}
        for r in col.aggregate(pipeline_reason):
            key = r.get("_id") or "unknown"
            by_reason[str(key)] = int(r.get("count", 0))

        # by node
        pipeline_node = [
            {"$group": {"_id": "$node_id", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
            {"$limit": 20},
        ]
        by_node = []
        for r in col.aggregate(pipeline_node):
            by_node.append({"node_id": r.get("_id"), "count": int(r.get("count", 0))})

        return jsonify(
            {
                "total_batches": int(total),
                "last_batch": {
                    "id": str(last.get("_id")) if last else None,
                    "node_id": last.get("node_id") if last else None,
                    "created_at": iso(last.get("created_at")) if last else None,
                    "closed_at": iso(last.get("closed_at")) if last else None,
                    "sample_count": last.get("sample_count") if last else None,
                    "closed_reason": last.get("closed_reason") if last else None,
                },
                "by_reason": by_reason,
                "by_node_top20": by_node,
            }
        )

    except Exception as e:
        return jsonify({"error": str(e)}), 400


# ================== MAIN ==================
if __name__ == "__main__":
    threading.Thread(target=mqtt_worker, daemon=True).start()
    threading.Thread(target=timeout_watcher, daemon=True).start()

    print("✓ Backend started (MQTT ingest + Mongo batch + FFT + Dashboard + History + Status)")
    app.run(host="0.0.0.0", port=5000, debug=False)
