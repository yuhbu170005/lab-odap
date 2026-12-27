from __future__ import annotations

import csv
import hashlib
import json
import os
import random
import signal
import sys
import tempfile
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError


def env_float(name: str, default: float) -> float:
    value = float(os.getenv(name, str(default)))
    if value < 0:
        raise ValueError(f"{name} must be greater than or equal to 0")
    return value


def env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


CSV_PATH = Path(os.getenv("CSV_PATH", "User0_credit_card_transactions.csv"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "credit-card-transactions")
MIN_DELAY_SECONDS = env_float("MIN_DELAY_SECONDS", 1.0)
MAX_DELAY_SECONDS = env_float("MAX_DELAY_SECONDS", 5.0)
LOOP = env_bool("LOOP", False)

if MAX_DELAY_SECONDS < MIN_DELAY_SECONDS:
    raise ValueError("MAX_DELAY_SECONDS must be greater than or equal to MIN_DELAY_SECONDS")

if not CSV_PATH.is_absolute():
    CSV_PATH = Path(__file__).resolve().parent.parent / CSV_PATH

STATE_PATH = Path(
    os.getenv(
        "PRODUCER_STATE_PATH",
        str(CSV_PATH.with_name(f"{CSV_PATH.name}.producer-state.json")),
    )
)
if not STATE_PATH.is_absolute():
    STATE_PATH = Path(__file__).resolve().parent.parent / STATE_PATH

running = True


def stop(_signum, _frame):
    global running
    running = False


def transaction_id_for(row: dict[str, str]) -> str:
    """Create the same ID whenever the same CSV record is sent again."""
    source_fields = {key: value for key, value in row.items() if key != "transaction_id"}
    canonical = json.dumps(
        source_fields,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def kafka_key_for(row: dict[str, str]) -> bytes:
    return f"{row.get('User', '')}-{row.get('Card', '')}".encode("utf-8")


def csv_fingerprint(csv_path: Path) -> str:
    digest = hashlib.sha256()
    with csv_path.open("rb") as csv_file:
        for chunk in iter(lambda: csv_file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_checkpoint(state_path: Path, topic: str, source_hash: str) -> int:
    if not state_path.exists():
        return 0

    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RuntimeError(
            f"Cannot read producer checkpoint {state_path}; fix or remove it to restart"
        ) from error

    if not isinstance(state, dict):
        raise RuntimeError(f"Invalid producer checkpoint format in {state_path}")
    if state.get("version") != 1:
        raise RuntimeError(f"Unsupported producer checkpoint version in {state_path}")
    if state.get("topic") != topic:
        raise RuntimeError(
            f"Producer checkpoint is for topic {state.get('topic')!r}, not {topic!r}; "
            "set PRODUCER_STATE_PATH or remove the checkpoint to start over"
        )
    if state.get("source_sha256") != source_hash:
        raise RuntimeError(
            f"CSV content differs from the file recorded in {state_path}; "
            "set PRODUCER_STATE_PATH or remove the checkpoint to start over"
        )

    next_record = state.get("next_record")
    if isinstance(next_record, bool) or not isinstance(next_record, int) or next_record < 0:
        raise RuntimeError(f"Invalid next_record in producer checkpoint {state_path}")
    return next_record


def save_checkpoint(
    state_path: Path,
    topic: str,
    source_hash: str,
    next_record: int,
) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": 1,
        "topic": topic,
        "source_sha256": source_hash,
        "next_record": next_record,
    }
    temporary_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            "w",
            encoding="utf-8",
            dir=state_path.parent,
            delete=False,
        ) as state_file:
            temporary_path = state_file.name
            json.dump(payload, state_file, separators=(",", ":"))
            state_file.flush()
            os.fsync(state_file.fileno())
        os.replace(temporary_path, state_path)
    finally:
        if temporary_path is not None and os.path.exists(temporary_path):
            os.unlink(temporary_path)


def count_csv_records(csv_path: Path) -> int:
    with csv_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        if reader.fieldnames is None:
            raise ValueError(f"CSV file has no header: {csv_path}")
        return sum(1 for _ in reader)


def send_rows(
    producer: KafkaProducer,
    topic: str,
    csv_path: Path,
    state_path: Path,
    source_hash: str,
    start_record: int,
    record_count: int,
) -> tuple[int, int, bool]:
    sent = 0
    next_record = start_record

    with csv_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        if reader.fieldnames is None:
            raise ValueError(f"CSV file has no header: {csv_path}")
        if start_record > record_count:
            raise ValueError(
                f"Producer checkpoint points to record {start_record}, "
                f"but the CSV contains only {record_count} records"
            )

        for record_index, row in enumerate(reader):
            if record_index < start_record:
                continue
            if not running:
                break

            row["transaction_id"] = transaction_id_for(row)
            future = producer.send(
                topic,
                key=kafka_key_for(row),
                value=row,
            )

            try:
                future.get(timeout=10)
            except KafkaError as error:
                print(
                    f"Failed to send CSV record {record_index + 1}: {error}",
                    file=sys.stderr,
                )
                raise

            sent += 1
            next_record = record_index + 1
            save_checkpoint(state_path, topic, source_hash, next_record)
            print(
                f"Sent CSV record {next_record}: "
                f"user={row.get('User')} card={row.get('Card')} topic={topic}"
            )

            if running:
                delay = random.uniform(MIN_DELAY_SECONDS, MAX_DELAY_SECONDS)
                time.sleep(delay)

    completed = running and next_record == record_count

    return sent, next_record, completed


def main() -> None:
    global running
    running = True
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    source_hash = csv_fingerprint(CSV_PATH)
    next_record = load_checkpoint(STATE_PATH, TOPIC, source_hash)
    record_count = count_csv_records(CSV_PATH)
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
        ).encode("utf-8"),
        key_serializer=lambda key: key,
        acks="all",
        retries=5,
        enable_idempotence=True,
    )

    completed = next_record == record_count
    try:
        total_sent = 0
        while running:
            sent, next_record, completed = send_rows(
                producer,
                TOPIC,
                CSV_PATH,
                STATE_PATH,
                source_hash,
                next_record,
                record_count,
            )
            total_sent += sent
            if not completed or not LOOP:
                break
            next_record = 0
            save_checkpoint(STATE_PATH, TOPIC, source_hash, next_record)

        if completed:
            print(f"Finished. Sent {total_sent} transaction(s).")
        else:
            print(
                f"Stopped. Sent {total_sent} transaction(s); "
                f"next run resumes at CSV record {next_record + 1}."
            )
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
