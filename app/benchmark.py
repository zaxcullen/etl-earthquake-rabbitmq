"""Script benchmark untuk membandingkan Skenario A (sekuensial tanpa RabbitMQ) vs Skenario B-D (RabbitMQ multi-worker)."""
import argparse
import os
import pathlib
import time
from datetime import datetime, timezone
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import pandas as pd
import psutil

import db
from config import Config
from models.Alert import Alert
from models.EarthQuake import EarthQuake
from models.Event import Event
from models.RawArchive import RawArchive
from services.ExtractService import ExtractService
from services.FeederService import FeederService
from services.MatchService import MatchService
from services.NLPService import NLPService
from services.RabbitMQService import RabbitMQService
from services.TransformService import TransformService

RESULTS_DIR = pathlib.Path('/app/benchmark_results')


def reset_state():
    """Mengosongkan seluruh tabel database, state entity matching, dan antrean RabbitMQ sebelum benchmark."""
    RawArchive.run_migration()
    EarthQuake.run_migration()
    Alert.run_migration()
    Event.run_migration()
    db.run("TRUNCATE raw_archive, seismic_records, felt_reports, alerts, event_links, events RESTART IDENTITY CASCADE;")
    MatchService.reset()
    try:
        RabbitMQService.setup_topology()
        RabbitMQService.purge_all_queues()
    except Exception as error:
        print(f"[WARN] RabbitMQ purge skipped: {error}")


def _dispatch_sequential(routing_key: str, message: dict):
    """Menjalankan seluruh tahap ETL secara berurutan di dalam 1 proses tanpa melalui RabbitMQ."""
    if routing_key.startswith('raw.'):
        FeederService.archive(message)
        outgoing_messages = TransformService.transform(message)
    elif routing_key.startswith('text.'):
        outgoing_messages = NLPService.process(message)
    elif routing_key.startswith('clean.seismic.') or routing_key.startswith('clean.alert.'):
        FeederService.load(message)
        outgoing_messages = MatchService.match(message)
    else:
        FeederService.load(message)
        outgoing_messages = []

    for next_key, next_message in outgoing_messages:
        _dispatch_sequential(next_key, next_message)


def run_baseline(max_days: int = None):
    """Menjalankan Skenario A (pemrosesan sekuensial tanpa broker) dan mencatat metrik throughput serta latensi."""
    reset_state()
    days = ExtractService.usgs_replay_days()
    if not days:
        raise RuntimeError("Dataset replay USGS kosong. Jalankan `python download_data.py` terlebih dahulu.")
    if max_days:
        days = days[:max_days]

    process = psutil.Process(os.getpid())
    process.cpu_percent(interval=None)
    start_time = time.perf_counter()

    for key, message in ExtractService.gdacs_replay():
        _dispatch_sequential(key, message)
    for day in days:
        for key, message in ExtractService.usgs_replay_day(day):
            _dispatch_sequential(key, message)

    wall_seconds = time.perf_counter() - start_time
    cpu_percent = process.cpu_percent(interval=None)
    memory_mb = process.memory_info().rss / (1024 * 1024)
    metrics = EarthQuake.get_benchmark_metrics('usgs')
    result_row = {
        'scenario': 'A_baseline',
        'wall_sec': round(wall_seconds, 3),
        'cpu_pct': round(cpu_percent, 1),
        'mem_mb': round(memory_mb, 1),
        **metrics,
    }
    _save_result(result_row)
    print(f"[BASELINE A] {result_row}")
    return result_row


def run_rabbitmq(label: str = 'B_1worker', replay_interval: float = 0.05, max_days: int = None):
    """Menjalankan skenario RabbitMQ (B/C/D), memantau kedalaman antrean, dan menghitung metrik akhir dari PostgreSQL."""
    reset_state()
    days = ExtractService.usgs_replay_days()
    if not days:
        raise RuntimeError("Dataset replay USGS kosong. Jalankan `python download_data.py` terlebih dahulu.")
    if max_days:
        days = days[:max_days]

    start_time = time.time()
    RabbitMQService.publish_batch('job.extract.gdacs', [
        {'source': 'gdacs', 'mode': 'replay', 'scheduled_at': datetime.now(timezone.utc).isoformat()}
    ])
    for day in days:
        RabbitMQService.publish_batch('job.extract.usgs', [
            {'source': 'usgs', 'mode': 'replay', 'day': day, 'scheduled_at': datetime.now(timezone.utc).isoformat()}
        ])
        if replay_interval > 0:
            time.sleep(replay_interval)

    queue_logs = []
    empty_streak = 0
    while empty_streak < 5:
        time.sleep(1)
        depths = RabbitMQService.get_queue_depths()
        queue_logs.append({'time_sec': round(time.time() - start_time, 1), **depths})
        pending_count = sum(count for name, count in depths.items() if name != Config.DLQ_NAME)
        empty_streak = empty_streak + 1 if pending_count == 0 else 0

    wall_seconds = time.time() - start_time
    metrics = EarthQuake.get_benchmark_metrics('usgs')
    result_row = {
        'scenario': label,
        'wall_sec': round(wall_seconds, 3),
        'cpu_pct': round(psutil.cpu_percent(interval=0.2), 1),
        'mem_mb': round(psutil.virtual_memory().used / (1024 * 1024), 1),
        **metrics,
    }
    _save_result(result_row)
    _plot_queue_depths(queue_logs, label)
    print(f"[RABBITMQ {label}] {result_row}")
    return result_row


def _save_result(result_row: dict):
    """Menyimpan atau memperbarui baris hasil skenario benchmark ke file results.csv."""
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = RESULTS_DIR / 'results.csv'
    df = pd.read_csv(csv_path) if csv_path.exists() else pd.DataFrame()
    df = df[df['scenario'] != result_row['scenario']] if not df.empty else df
    df = pd.concat([df, pd.DataFrame([result_row])], ignore_index=True)
    df.to_csv(csv_path, index=False)


def _plot_queue_depths(queue_logs: list, label: str):
    """Membuat grafik garis kedalaman antrean RabbitMQ terhadap waktu untuk tiap skenario."""
    if not queue_logs:
        return
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(queue_logs).set_index('time_sec')
    active_columns = [col for col in df.columns if col != Config.DLQ_NAME and df[col].max() > 0]
    if not active_columns:
        return
    axis = df[active_columns].plot(figsize=(10, 4), title=f'RabbitMQ Queue Depth ({label})')
    axis.set_xlabel('Time (seconds)')
    axis.set_ylabel('Message Count')
    plt.tight_layout()
    plt.savefig(RESULTS_DIR / f'queue_depth_{label}.png', dpi=150)
    plt.close()


def plot_summary():
    """Membaca results.csv dan menghasilkan grafik batang perbandingan throughput serta latensi P95."""
    csv_path = RESULTS_DIR / 'results.csv'
    if not csv_path.exists():
        print("Belum ada results.csv")
        return
    df = pd.read_csv(csv_path)
    print(df.to_string(index=False))

    for metric_col, chart_title, filename in (
        ('throughput', 'Throughput Comparison Scenarios A-D (records/sec)', 'throughput_comparison.png'),
        ('latency_p95', 'P95 Processing Latency (seconds)', 'latency_comparison.png'),
    ):
        if metric_col not in df.columns:
            continue
        axis = df.plot.bar(x='scenario', y=metric_col, legend=False, figsize=(8, 4), title=chart_title)
        axis.set_xlabel('Scenario')
        axis.set_ylabel(metric_col)
        plt.tight_layout()
        plt.savefig(RESULTS_DIR / filename, dpi=150)
        plt.close()
    print(f"[OK] Charts saved to {RESULTS_DIR}")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Benchmark ETL QuakeSync (Baseline vs RabbitMQ)')
    parser.add_argument('mode', choices=['baseline', 'rabbitmq', 'plot'])
    parser.add_argument('--label', default='B_1worker')
    parser.add_argument('--interval', type=float, default=0.05)
    parser.add_argument('--max-days', type=int, default=None)
    args = parser.parse_args()

    if args.mode == 'baseline':
        run_baseline(max_days=args.max_days)
    elif args.mode == 'rabbitmq':
        run_rabbitmq(label=args.label, replay_interval=args.interval, max_days=args.max_days)
    else:
        plot_summary()
