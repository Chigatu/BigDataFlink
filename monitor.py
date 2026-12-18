"""Ждём реального выполнения Flink и фиксации смещений группой flink-sales."""
import json
from time import monotonic, sleep
from urllib.request import urlopen

from confluent_kafka import Consumer, TopicPartition


def rest(path):
    with urlopen("http://jobmanager:8081" + path, timeout=5) as response:
        return json.load(response)


def running():
    deadline = monotonic() + 150
    while monotonic() < deadline:
        jobs = rest("/jobs/overview")["jobs"]
        for job in jobs:
            if job["state"] == "RUNNING" and job["tasks"]["running"] == job["tasks"]["total"]:
                return job["jid"]
            if job["state"] in ("CANCELED", "FAILED", "FINISHED"):
                raise RuntimeError(f"Flink: {job['state']}, {job['jid']}")
        sleep(2)
    raise TimeoutError("Задание Flink не запустилось за 150 с")


def offsets():
    # Только запрос метаданных. Этот клиент не подписывается на топик.
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "flink-sales",
                         "enable.auto.commit": False, "enable.auto.offset.store": False})
    try:
        partition = TopicPartition("sales", 0)
        low, high = consumer.get_watermark_offsets(partition, timeout=15)
        committed = consumer.committed([partition], timeout=15)[0].offset
        return low, high, committed
    finally:
        consumer.close()


def wait_until_caught_up():
    jid = running()
    deadline = monotonic() + 180
    while monotonic() < deadline:
        low, high, committed = offsets()
        if low != 0 or high == 0 or high % 10000:
            raise ValueError(f"Ожидались полные партии Kafka, получили [{low}, {high})")
        checkpoints = rest(f"/jobs/{jid}/checkpoints")["counts"]["completed"]
        state = rest(f"/jobs/{jid}")
        if committed == high and checkpoints > 0 and state["state"] == "RUNNING":
            # Метрики REST обновляются реже, чем Kafka фиксирует смещения.
            # После перезапуска счётчики отражают только текущий запуск задания.
            vertices = state["vertices"]
            counts = [v["metrics"]["write-records"] for v in vertices if v["name"].startswith("Source:")]
            counts += [v["metrics"]["read-records"] for v in vertices if not v["name"].startswith("Source:")]
            if len(counts) != 3 or len(set(counts)) != 1:
                sleep(2)
                continue
            print(f"Flink {jid} RUNNING, успешных checkpoint: {checkpoints}")
            for vertex in state["vertices"]:
                m = vertex["metrics"]
                print(f"{vertex['name']}: in={m['read-records']}, out={m['write-records']}")
            print(f"sales-0: start={low}, end={high}, flink-sales={committed}, lag={high-committed}")
            return
        sleep(2)
    raise TimeoutError(f"flink-sales={committed}, end={high}, checkpoints={checkpoints}")


if __name__ == "__main__":
    wait_until_caught_up()
