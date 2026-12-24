"""CPU and memory gauges via psutil (prometheus_client's own are Linux only)."""

import psutil
from prometheus_client import Gauge

_process = psutil.Process()
Gauge("aether_process_cpu_seconds", "User and system CPU time used.").set_function(
    lambda: sum(_process.cpu_times()[:2]))
Gauge("aether_process_resident_memory_bytes", "Resident memory.").set_function(
    lambda: _process.memory_info().rss)
