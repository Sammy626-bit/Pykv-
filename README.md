import os
import json
import asyncio
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from collections import OrderedDict
from threading import Lock

LOG_FILE = "pykv.log"


# -----------------------------
# LRU Cache Layer
# -----------------------------
class LRUCache:
    def __init__(self, capacity: int):
        self.capacity = capacity
        self.cache = OrderedDict()

    def get(self, key):
        if key not in self.cache:
            return None
        self.cache.move_to_end(key)  # mark as recently used
        return self.cache[key]

    def put(self, key, value):
        if key in self.cache:
            self.cache.move_to_end(key)
        self.cache[key] = value
        if len(self.cache) > self.capacity:
            evicted = self.cache.popitem(last=False)  # remove LRU
            return evicted[0]
        return None

    def delete(self, key):
        if key in self.cache:
            del self.cache[key]


# -----------------------------
# Persistence Layer
# -----------------------------
class PersistenceManager:
    def __init__(self, log_file):
        self.log_file = log_file
        self.lock = Lock()

    def append(self, operation):
        with self.lock:
            with open(self.log_file, "a") as f:
                f.write(json.dumps(operation) + "\n")

    def recover(self):
        data = {}
        if not os.path.exists(self.log_file):
            return data

        with open(self.log_file, "r") as f:
            for line in f:
                op = json.loads(line.strip())
                if op["type"] == "SET":
                    data[op["key"]] = op["value"]
                elif op["type"] == "DEL" and op["key"] in data:
                    del data[op["key"]]
        return data


# -----------------------------
# Core Store
# -----------------------------
class PyKVStore:
    def __init__(self, capacity=5):
        self.cache = LRUCache(capacity)
        self.persistence = PersistenceManager(LOG_FILE)

        recovered = self.persistence.recover()
        for k, v in recovered.items():
            self.cache.put(k, v)

    def get(self, key):
        val = self.cache.get(key)
        if val is None:
            raise KeyError("Key not found")
        return val

    def set(self, key, value):
        evicted = self.cache.put(key, value)
        self.persistence.append({"type": "SET", "key": key, "value": value})
        return evicted

    def delete(self, key):
        self.cache.delete(key)
        self.persistence.append({"type": "DEL", "key": key})

    def keys(self):
        return list(self.cache.cache.keys())


# -----------------------------
# FastAPI Layer
# -----------------------------
app = FastAPI()
store = PyKVStore(capacity=3)


class KeyValue(BaseModel):
    key: str
    value: str


@app.get("/get/{key}")
async def get_value(key: str):
    try:
        return {"key": key, "value": store.get(key)}
    except KeyError:
        raise HTTPException(status_code=404, detail="Key not found")


@app.post("/set")
async def set_value(data: KeyValue):
    evicted = store.set(data.key, data.value)
    return {
        "status": "stored",
        "evicted_key": evicted
    }


@app.delete("/delete/{key}")
async def delete_value(key: str):
    store.delete(key)
    return {"status": "deleted"}


@app.get("/keys")
async def list_keys():
    return {"keys": store.keys()}
 
