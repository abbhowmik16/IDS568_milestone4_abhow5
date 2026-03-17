import json
import os
import matplotlib.pyplot as plt

os.makedirs("plots", exist_ok=True)

files = [
    "outputs/metrics_local1.json",
    "outputs/metrics_local4.json",
    "outputs/metrics_p8.json",
    "outputs/metrics_p16.json",
    "outputs/metrics_p32.json",
]

data = []
for f in files:
    with open(f, "r", encoding="utf-8") as fh:
        data.append(json.load(fh))

labels = [f'{d["master"]} / p={d["shuffle_partitions"]}' for d in data]
runtime = [d["runtime_sec"] for d in data]
memory = [d["peak_memory_gb_driver"] for d in data]

plt.figure(figsize=(10, 5))
plt.bar(labels, runtime)
plt.xticks(rotation=30, ha="right")
plt.ylabel("Seconds")
plt.title("Runtime Comparison")
plt.tight_layout()
plt.savefig("plots/runtime_comparison.png")

plt.figure(figsize=(10, 5))
plt.bar(labels, memory)
plt.xticks(rotation=30, ha="right")
plt.ylabel("GB")
plt.title("Peak Memory Comparison")
plt.tight_layout()
plt.savefig("plots/memory_comparison.png")

print("Plots saved in plots folder.")