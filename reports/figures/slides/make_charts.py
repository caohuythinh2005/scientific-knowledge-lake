"""Charts for the Vietnamese slide deck. Numbers are the medians reported in the report."""
import sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

OUT = sys.argv[1]
INK, INK2, GRID, BASE = "#191919", "#666666", "#e6e6e6", "#9e9e9e"
C1, C2, C3 = "#257de0", "#f47230", "#00b894"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": "#bdbdbd",
                     "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2})


def style(ax, ylabel=None):
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)
    if ylabel:
        ax.set_ylabel(ylabel, fontsize=9)


def grouped(ax, groups, series, colors, fmt="{:.1f}", fail=None):
    n = len(series)
    w = 0.8 / n
    for i, (name, vals) in enumerate(series.items()):
        xs = [g + (i - (n - 1) / 2) * w for g in range(len(groups))]
        for x, v in zip(xs, vals):
            if v is None:
                ax.text(x, 1.5, fail, rotation=90, ha="center", va="bottom", fontsize=8, color="#c0392b")
                continue
            ax.bar(x, v, w * 0.92, color=colors[i], label=name if x == xs[0] or True else None)
            ax.text(x, v + 0.8, fmt.format(v), ha="center", va="bottom", fontsize=7.5, color=INK)
    ax.set_xticks(range(len(groups)), groups)
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in colors]
    ax.legend(handles, list(series), frameon=False, fontsize=8.5, loc="upper left", ncol=n)


def save(fig, name):
    fig.tight_layout()
    fig.savefig(f"{OUT}/{name}", dpi=220)
    plt.close(fig)
    print("saved", name)


# 1. Institution join strategy
fig, ax = plt.subplots(figsize=(6.2, 3.1))
grouped(ax, ["5 GB", "20 GB", "39 GB"],
        {"Sort-merge": [10.4, 23.1, 35.5], "Repartition": [10.7, 21.1, 35.5], "Broadcast": [10.0, 21.2, 31.1]},
        [BASE, C2, C1])
ax.set_ylim(0, 44)
style(ax, "Thời gian (s), trung vị 3 vòng")
save(fig, "join.png")

# 2. Citation join (big x big)
fig, ax = plt.subplots(figsize=(6.2, 3.1))
grouped(ax, ["5 GB", "20 GB", "39 GB"],
        {"Sort-merge": [11.3, 23.1, 37.1], "Shuffled hash": [11.6, 20.5, 34.0], "Broadcast": [18.3, None, None]},
        [BASE, C3, C1], fail="lỗi > 300 s")
ax.set_ylim(0, 46)
style(ax, "Thời gian (s)")
save(fig, "cite.png")

# 3. Skew variants on 39 GB (one session)
names = ["Sort-merge", "AQE (không nén shuffle)", "Salting key nóng", "Broadcast key nóng"]
runtime = [60.6, 51.4, 64.5, 79.2]
longest = [20.2, 8.3, 5.0, 3.0]
fig, axs = plt.subplots(1, 2, figsize=(7.6, 2.9), sharey=True)
for ax, vals, title in ((axs[0], runtime, "Thời gian truy vấn (s)"), (axs[1], longest, "Task chậm nhất (s)")):
    cols = [BASE, C1, C2, C3]
    ax.barh(range(4), vals, color=cols, height=0.62)
    for y, v in enumerate(vals):
        ax.text(v + max(vals) * 0.02, y, f"{v:.1f}", va="center", fontsize=8.5, color=INK)
    ax.set_yticks(range(4), names)
    ax.set_title(title, fontsize=9.5, color=INK, loc="left")
    ax.set_xlim(0, max(vals) * 1.18)
    for s in ("top", "right", "bottom"):
        ax.spines[s].set_visible(False)
    ax.grid(axis="x", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)
axs[0].invert_yaxis()
save(fig, "skew39.png")

# 4. Peer join per cohort (sort-merge vs AQE vs salted)
fig, ax = plt.subplots(figsize=(6.2, 3.1))
grouped(ax, ["5 GB", "20 GB", "39 GB"],
        {"Sort-merge": [29.9, 39.8, 65.1], "AQE": [29.3, 41.1, 64.7], "Salting 16 bucket": [21.1, 31.6, 58.0]},
        [BASE, C1, C2])
ax.set_ylim(0, 80)
style(ax, "Thời gian (s)")
save(fig, "peers.png")

# 5. Scale-out
fig, axs = plt.subplots(1, 2, figsize=(7.6, 3.0))
ex = [1, 2, 4]
data = {"5 GB": ([21.4, 15.2, 11.6], C1), "20 GB": ([66.2, 35.4, 21.4], C2), "39 GB": ([123.0, 63.7, 35.8], C3)}
for name, (vals, c) in data.items():
    axs[0].plot(ex, vals, "-o", color=c, lw=2, ms=5, label=name)
    axs[1].plot(ex, [vals[0] / v for v in vals], "-o", color=c, lw=2, ms=5, label=name)
axs[1].plot(ex, ex, "--", color=BASE, lw=1.2, label="Lý tưởng")
for ax, yl in ((axs[0], "Thời gian (s)"), (axs[1], "Speed-up so với 1 executor")):
    ax.set_xticks(ex)
    ax.set_xlabel("Số executor", fontsize=9)
    style(ax, yl)
axs[0].legend(frameon=False, fontsize=8.5)
axs[1].legend(frameon=False, fontsize=8.5, loc="upper left")
save(fig, "scale.png")

# 6. Shuffle partitions sweep
parts = [8, 16, 32, 64, 128]
fig, axs = plt.subplots(1, 2, figsize=(7.6, 2.8))
axs[0].plot(parts, [36.7, 35.6, 36.6, 37.4, 40.3], "-o", color=C1, lw=2, ms=5)
axs[1].plot(parts, [480, 256, 192, 160, 160], "-o", color=C2, lw=2, ms=5)
for ax, yl in ((axs[0], "Thời gian (s)"), (axs[1], "Bộ nhớ đỉnh mỗi task (MB)")):
    ax.set_xscale("log", base=2)
    ax.set_xticks(parts, [str(p) for p in parts])
    ax.set_xlabel("spark.sql.shuffle.partitions", fontsize=9)
    style(ax, yl)
axs[0].set_ylim(30, 42)
axs[1].set_ylim(0, 520)
save(fig, "partitions.png")

# 7. Fault recovery on 39 GB
fig, ax = plt.subplots(figsize=(6.2, 3.0))
grouped(ax, ["Cặp 1", "Cặp 2", "Cặp 3"],
        {"Baseline": [66.6, 66.1, 66.1], "Mất 1 executor": [169.9, 165.9, 185.3]}, [BASE, C2])
ax.set_ylim(0, 215)
style(ax, "Thời gian (s)")
save(fig, "fault.png")
