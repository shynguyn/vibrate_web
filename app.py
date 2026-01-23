# app.py
import os
import json
import uuid
import time
import threading
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, Optional, List, Tuple

import numpy as np
from flask import Flask, jsonify, request, render_template
from pymongo import MongoClient, DESCENDING
from bson import ObjectId

import paho.mqtt.client as mqtt
from scipy.signal import butter, filtfilt

import joblib
from statsmodels.tsa.ar_model import AutoReg
import warnings

warnings.filterwarnings("ignore")

# ============================================================
# TIMEZONE (VIETNAM)
# ============================================================
VN_TZ = timezone(timedelta(hours=7))


def now_vn() -> datetime:
    return datetime.now(VN_TZ)


def iso(dt: Optional[datetime]) -> Optional[str]:
    if not dt:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(VN_TZ).isoformat()


# ============================================================
# CONFIG
# ============================================================
MQTT_BROKER = os.getenv("MQTT_BROKER", "broker.emqx.io")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "bridge/json/batch")


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb+srv://cuongvietnguyen189:vietcuong1809@nguyenvietcuong.t83pqqy.mongodb.net/?appName=nguyenvietcuong"
)

DB_NAME = os.getenv("DB_NAME", "adxl345")
COLLECTION_NAME = os.getenv("COLLECTION_NAME", "measurements")

# Batch buffer config
TARGET_SAMPLES = int(os.getenv("TARGET_SAMPLES", "2000"))
INACTIVITY_TIMEOUT_MIN = float(os.getenv("INACTIVITY_TIMEOUT_MIN", "0.5"))
INACTIVITY_TIMEOUT_SEC = INACTIVITY_TIMEOUT_MIN * 60
WATCH_INTERVAL_SEC = float(os.getenv("WATCH_INTERVAL_SEC", "2"))

# FFT defaults
DEFAULT_FS = float(os.getenv("DEFAULT_FS", "200"))
DEFAULT_LOWCUT = float(os.getenv("DEFAULT_LOWCUT", "0.5"))
DEFAULT_HIGHCUT = float(os.getenv("DEFAULT_HIGHCUT", "80"))
DEFAULT_FILTER_ORDER = int(os.getenv("DEFAULT_FILTER_ORDER", "4"))

# ADXL345: 3.9 mg/LSB -> m/s²
LSB_TO_MS2 = 0.0039 * 9.80665

# Time-domain downsample to reduce response size (dashboard)
TIME_DECIMATE = int(os.getenv("TIME_DECIMATE", "1"))  # 1=full, 2/4=smaller payload

# ============================================================
# MODEL CONFIG (OCSVM + DI)
# ============================================================
MODEL_PATH = os.getenv("MODEL_PATH", "./ocsvm_shm_model.pkl")

# True nếu train model bằng m/s², False nếu train bằng raw (LSB)
CONVERT_TO_MS2_MODEL = os.getenv("CONVERT_TO_MS2_MODEL", "false").lower() == "true"

ocsvm = None
scaler = None
threshold = None
support_vectors = None
AR_ORDER = 0
FS_MODEL = 0
USE_FILTER_MODEL = False
EPSILON = 1e-6

mu_DI = None
Sigma_inv_DI = None

# ============================================================
# FLASK
# ============================================================
app = Flask(__name__)

# ============================================================
# MONGO
# ============================================================
mongo = MongoClient(MONGO_URI)
db = mongo[DB_NAME]
col = db[COLLECTION_NAME]
print("✓ Mongo connected")

try:
    col.create_index([("created_at", DESCENDING)])
    col.create_index([("node_id", 1), ("created_at", DESCENDING)])
except Exception as e:
    print("⚠️ Mongo index warning:", e)


# ============================================================
# LOAD MODEL (ONLY ONCE)
# ============================================================
def compute_DI_params(sv: np.ndarray, epsilon: float = 1e-6) -> Tuple[np.ndarray, np.ndarray]:
    mu = np.mean(sv, axis=0)
    Sigma = np.cov(sv, rowvar=False)
    Sigma = Sigma + epsilon * np.eye(Sigma.shape[0])
    Sigma_inv = np.linalg.pinv(Sigma)
    return mu, Sigma_inv


def load_model():
    global ocsvm, scaler, threshold, support_vectors
    global AR_ORDER, FS_MODEL, USE_FILTER_MODEL, EPSILON
    global mu_DI, Sigma_inv_DI

    try:
        model_data = joblib.load(MODEL_PATH)

        ocsvm = model_data["ocsvm"]
        scaler = model_data["scaler"]
        threshold = float(model_data["threshold"])
        support_vectors = model_data["support_vectors"]

        AR_ORDER = int(model_data["AR_ORDER"])
        FS_MODEL = int(model_data["FS"])
        USE_FILTER_MODEL = bool(model_data["USE_FILTER"])
        EPSILON = float(model_data.get("EPSILON", 1e-6))

        # DI params
        if support_vectors is not None and hasattr(support_vectors, "shape") and support_vectors.size > 0:
            mu_DI, Sigma_inv_DI = compute_DI_params(np.asarray(support_vectors), EPSILON)
        else:
            mu_DI, Sigma_inv_DI = None, None

        print("✅ MODEL LOADED")
        print("--------------------------------------")
        print("MODEL_PATH:", MODEL_PATH)
        print("AR_ORDER:", AR_ORDER)
        print("FS_MODEL:", FS_MODEL)
        print("USE_FILTER_MODEL:", USE_FILTER_MODEL)
        print("EPSILON:", EPSILON)
        print("Threshold:", threshold)
        if support_vectors is not None:
            print("SupportVectors:", np.asarray(support_vectors).shape)
        else:
            print("SupportVectors: None")
        print("CONVERT_TO_MS2_MODEL:", CONVERT_TO_MS2_MODEL)
        print("--------------------------------------\n")

    except Exception as e:
        ocsvm = None
        scaler = None
        threshold = None
        support_vectors = None
        mu_DI = None
        Sigma_inv_DI = None
        print("❌ Model load error:", e)


load_model()

# ============================================================
# GLOBAL STATE (MQTT BUFFER)
# ============================================================
lock = threading.Lock()
state: Dict[str, Dict[str, Any]] = {}


def ensure_node(node_id: str):
    if node_id not in state:
        state[node_id] = {
            "created_at": now_vn(),
            "last_msg_ts": time.time(),
            "samples": [],
            "last_flush_at": None,
            "last_flush_reason": None,
            "last_flush_count": 0,
        }


def reset_node(node_id: str):
    prev = state.get(node_id, {})
    state[node_id] = {
        "created_at": now_vn(),
        "last_msg_ts": time.time(),
        "samples": [],
        "last_flush_at": prev.get("last_flush_at"),
        "last_flush_reason": prev.get("last_flush_reason"),
        "last_flush_count": prev.get("last_flush_count", 0),
    }


def flush_node(node_id: str, reason: str):
    st = state.get(node_id)
    if not st or not st.get("samples"):
        reset_node(node_id)
        return

    doc = {
        "node_id": node_id,
        "created_at": st["created_at"],
        "closed_at": now_vn(),
        "sample_count": len(st["samples"]),
        "samples": st["samples"],
        "closed_reason": reason,
    }

    col.insert_one(doc)
    print(f"✓ Mongo saved | node={node_id} samples={len(st['samples'])} reason={reason}")

    st["last_flush_at"] = doc["closed_at"]
    st["last_flush_reason"] = reason
    st["last_flush_count"] = doc["sample_count"]

    reset_node(node_id)


# ============================================================
# MQTT CALLBACKS
# ============================================================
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

        node_id = str(data.get("node_id", "unknown"))
        samples = data.get("samples", [])

        if not isinstance(samples, list) or not samples:
            return

        with lock:
            ensure_node(node_id)
            st = state[node_id]
            st["last_msg_ts"] = time.time()

            # Append until full
            for s in samples:
                if len(st["samples"]) >= TARGET_SAMPLES:
                    break
                st["samples"].append(
                    {"x": s.get("x"), "y": s.get("y"), "z": s.get("z")}
                )

            if len(st["samples"]) >= TARGET_SAMPLES:
                flush_node(node_id, "full")

    except Exception as e:
        print("✗ MQTT message error:", e)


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


def timeout_watcher():
    while True:
        time.sleep(WATCH_INTERVAL_SEC)
        now_ts = time.time()

        with lock:
            for node_id, st in list(state.items()):
                if not st.get("samples"):
                    continue
                idle = now_ts - st.get("last_msg_ts", now_ts)
                if idle >= INACTIVITY_TIMEOUT_SEC:
                    flush_node(node_id, "timeout")


# ============================================================
# DSP HELPERS
# ============================================================
def butter_bandpass(data: np.ndarray, lowcut: float, highcut: float, fs: float, order: int = 4) -> np.ndarray:
    nyq = 0.5 * fs
    low = max(lowcut / nyq, 1e-6)
    high = min(highcut / nyq, 0.999999)
    if low >= high:
        raise ValueError("Invalid bandpass: lowcut must be < highcut and within (0, fs/2).")
    b, a = butter(order, [low, high], btype="band")
    return filtfilt(b, a, data)


def axis_series(samples: List[Dict[str, Any]], axis: str) -> np.ndarray:
    out = []
    for s in samples:
        v = s.get(axis, 0)
        try:
            out.append(float(v) if v is not None else 0.0)
        except Exception:
            out.append(0.0)
    return np.array(out, dtype=float)


def load_latest_doc(node_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
    q: Dict[str, Any] = {}
    if node_id:
        q["node_id"] = node_id
    return col.find_one(q, sort=[("created_at", -1)])


def load_doc_by_id(doc_id: str) -> Optional[Dict[str, Any]]:
    try:
        oid = ObjectId(doc_id)
    except Exception:
        return None
    return col.find_one({"_id": oid})


# ============================================================
# FFT (FILTERED TIME DOMAIN ONLY)  ✅ chỉ trả filtered_ms2 theo yêu cầu
# ============================================================
def compute_fft_from_doc(
    doc: Dict[str, Any],
    axis: str,
    fs: float,
    lowcut: float,
    highcut: float,
    order: int,
    xlim_hz: float,
    peak_ratio: float,
) -> Dict[str, Any]:
    samples = doc.get("samples", [])
    if not samples:
        raise ValueError("Document has no samples.")

    raw = axis_series(samples, axis=axis)          # raw LSB
    acc = raw * LSB_TO_MS2                         # m/s²

    # bandpass filter (time-domain)
    filt = butter_bandpass(acc, lowcut, highcut, fs, order=order)

    # ---- time-domain output (optional decimation) ----
    if TIME_DECIMATE > 1:
        filt_out = filt[::TIME_DECIMATE]
        t_out = (np.arange(len(filt)) / fs)[::TIME_DECIMATE]
    else:
        filt_out = filt
        t_out = np.arange(len(filt)) / fs

    # ---- FFT is computed from FULL filtered signal (not decimated) ----
    sig = filt - np.mean(filt)
    n = len(sig)

    Y = np.fft.fft(sig)
    P2 = np.abs(Y) / n
    P1 = P2[: n // 2 + 1].copy()
    if len(P1) > 2:
        P1[1:-1] *= 2

    f = fs * np.arange(0, n // 2 + 1) / n

    mask = f <= float(xlim_hz)
    f_out = f[mask]
    P_out = P1[mask]

    # peaks
    peaks = []
    if P_out.size > 0:
        thr = float(peak_ratio) * float(P_out.max())
        idx = np.where(P_out > thr)[0]
        if idx.size > 0:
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
            "time_decimate": TIME_DECIMATE,
        },
        "time": {
            "t": t_out.tolist(),
            "filtered_ms2": filt_out.tolist(),  # ✅ chỉ trả filtered_ms2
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


# ============================================================
# PREDICT (AR + OCSVM + DI)
# ============================================================
def preprocess_signal_model(z: np.ndarray, use_filter: bool, fs: int) -> np.ndarray:
    z = z - np.mean(z)
    if use_filter:
        z = butter_bandpass(z, 0.5, 30, fs, order=4)
    return z


def extract_features_ar(z: np.ndarray, p: int) -> np.ndarray:
    if p <= 0:
        raise ValueError("AR_ORDER must be > 0")
    model = AutoReg(z, lags=p, old_names=False)
    res = model.fit()
    coeffs = res.params[1:]  # skip intercept
    if len(coeffs) < p:
        coeffs = np.pad(coeffs, (0, p - len(coeffs)), mode="constant")
    coeffs = coeffs[:p]
    return coeffs.reshape(1, -1)


def predict_from_doc(doc: Dict[str, Any], axis: str) -> Dict[str, Any]:
    if ocsvm is None or scaler is None or threshold is None:
        raise ValueError("Model not loaded")
    if mu_DI is None or Sigma_inv_DI is None:
        raise ValueError("DI params not initialized (support_vectors missing?)")

    samples = doc.get("samples", [])
    if not samples:
        raise ValueError("Document has no samples")

    raw = axis_series(samples, axis=axis)
    z_unit = raw * LSB_TO_MS2 if CONVERT_TO_MS2_MODEL else raw

    z_proc = preprocess_signal_model(z_unit, USE_FILTER_MODEL, FS_MODEL)
    feat_ar = extract_features_ar(z_proc, AR_ORDER)
    feat_scaled = scaler.transform(feat_ar)

    diff = feat_scaled - mu_DI.reshape(1, -1)
    DI = float((diff @ Sigma_inv_DI @ diff.T)[0, 0])

    pred_DI = 1 if DI > threshold else 0
    pred_label = "DAMAGED" if pred_DI == 1 else "NORMAL"

    score = float(ocsvm.decision_function(feat_scaled)[0])
    raw_pred = int(ocsvm.predict(feat_scaled)[0])

    return {
        "DI": DI,
        "threshold": float(threshold),
        "DI_result": pred_label,
        "ocsvm_score": score,
        "ocsvm_raw_pred": raw_pred,
        "axis": axis,
    }


# ============================================================
# ROUTES
# ============================================================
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
                "predict_latest": "/predict/latest",
                "predict_by_id": "/predict/by_id",
                "predict_history": "/predict/history",
            },
        }
    )


@app.get("/dashboard")
def dashboard():
    return render_template("dashboard.html")


@app.get("/stats")
def stats():
    # returns { node_id: {...}, node_id2: {...} } to match your current usage
    with lock:
        now_ts = time.time()
        out = {}
        for node_id, st in state.items():
            out[node_id] = {
                "buffered_samples": len(st.get("samples", [])),
                "created_at": iso(st.get("created_at")),
                "idle_seconds": int(now_ts - st.get("last_msg_ts", now_ts)),
                "last_flush_at": iso(st.get("last_flush_at")),
                "last_flush_reason": st.get("last_flush_reason"),
                "last_flush_count": st.get("last_flush_count", 0),
            }
    return jsonify(out)


# ---------------- FFT ----------------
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

        result = compute_fft_from_doc(doc, axis, fs, lowcut, highcut, order, xlim, peak_ratio)
        return jsonify(result)

    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.get("/fft/by_id")
def fft_by_id():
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

        result = compute_fft_from_doc(doc, axis, fs, lowcut, highcut, order, xlim, peak_ratio)
        return jsonify(result)

    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.get("/fft/history")
def fft_history():
    try:
        limit = int(request.args.get("limit", "50"))
        limit = max(1, min(limit, 200))
        node_id = request.args.get("node_id")

        q: Dict[str, Any] = {}
        if node_id:
            q["node_id"] = node_id

        cur = (
            col.find(
                q,
                projection={"node_id": 1, "created_at": 1, "closed_at": 1, "sample_count": 1, "closed_reason": 1},
            )
            .sort("created_at", -1)
            .limit(limit)
        )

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


# ---------------- PREDICT ----------------
@app.get("/predict/latest")
def predict_latest():
    try:
        node_id = request.args.get("node_id")
        axis = request.args.get("axis", "z")

        doc = load_latest_doc(node_id=node_id)
        if not doc:
            return jsonify({"error": "No document found"}), 404

        pred = predict_from_doc(doc, axis=axis)

        return jsonify(
            {
                "meta": {
                    "id": str(doc.get("_id")),
                    "node_id": doc.get("node_id"),
                    "created_at": iso(doc.get("created_at")),
                    "closed_at": iso(doc.get("closed_at")),
                    "sample_count": doc.get("sample_count"),
                    "closed_reason": doc.get("closed_reason"),
                },
                "prediction": pred,
            }
        )

    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.get("/predict/by_id")
def predict_by_id():
    try:
        doc_id = request.args.get("id")
        if not doc_id:
            return jsonify({"error": "Missing query param: id"}), 400

        axis = request.args.get("axis", "z")

        doc = load_doc_by_id(doc_id)
        if not doc:
            return jsonify({"error": "Document not found"}), 404

        pred = predict_from_doc(doc, axis=axis)

        return jsonify(
            {
                "meta": {
                    "id": str(doc.get("_id")),
                    "node_id": doc.get("node_id"),
                    "created_at": iso(doc.get("created_at")),
                    "closed_at": iso(doc.get("closed_at")),
                    "sample_count": doc.get("sample_count"),
                    "closed_reason": doc.get("closed_reason"),
                },
                "prediction": pred,
            }
        )

    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.get("/predict/history")
def predict_history():
    try:
        limit = int(request.args.get("limit", "20"))
        limit = max(1, min(limit, 100))
        node_id = request.args.get("node_id")
        axis = request.args.get("axis", "z")

        q: Dict[str, Any] = {}
        if node_id:
            q["node_id"] = node_id

        cur = col.find(q).sort("created_at", -1).limit(limit)

        out = []
        for doc in cur:
            try:
                pred = predict_from_doc(doc, axis=axis)
            except Exception as e:
                pred = {"error": str(e)}

            out.append(
                {
                    "meta": {
                        "id": str(doc.get("_id")),
                        "node_id": doc.get("node_id"),
                        "created_at": iso(doc.get("created_at")),
                        "closed_at": iso(doc.get("closed_at")),
                        "sample_count": doc.get("sample_count"),
                        "closed_reason": doc.get("closed_reason"),
                    },
                    "prediction": pred,
                }
            )

        return jsonify(out)

    except Exception as e:
        return jsonify({"error": str(e)}), 400


# ---------------- MONGO STATUS ----------------
@app.get("/mongo/status")
def mongo_status():
    try:
        total = col.estimated_document_count()

        last = col.find_one(
            {},
            projection={"node_id": 1, "created_at": 1, "closed_at": 1, "sample_count": 1, "closed_reason": 1},
            sort=[("created_at", -1)],
        )

        pipeline_reason = [
            {"$group": {"_id": "$closed_reason", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
        ]
        by_reason: Dict[str, int] = {}
        for r in col.aggregate(pipeline_reason):
            key = r.get("_id") or "unknown"
            by_reason[str(key)] = int(r.get("count", 0))

        pipeline_node = [
            {"$group": {"_id": "$node_id", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
            {"$limit": 20},
        ]
        by_node = [{"node_id": r.get("_id"), "count": int(r.get("count", 0))} for r in col.aggregate(pipeline_node)]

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


# ============================================================
# MAIN
# ============================================================
if __name__ == "__main__":
    threading.Thread(target=mqtt_worker, daemon=True).start()
    threading.Thread(target=timeout_watcher, daemon=True).start()

    print("✓ Backend started (MQTT ingest + Mongo batch + FFT + Prediction + Dashboard + History + Status)")
    app.run(host="0.0.0.0", port=5000, debug=False)

if __name__ == "__main__":
    import os
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)

