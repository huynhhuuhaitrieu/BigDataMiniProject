"""Draw the English figures for report/main.tex from the measured results.

Reads only data/, labels/ and assess/results/*.json (nothing is typed in by hand):

    python report/make_figures.py        # needs matplotlib and pandas
"""
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / 'assess' / 'results'
OUT = Path(__file__).resolve().parent / 'figures'
WINDOWS = json.loads((ROOT / 'labels' / 'combined_windows.json').read_text(encoding='utf-8'))
STATIC, ROLLING, GREY, SHADE = '#d9480f', '#1864ab', '#868e96', '#ffd8a8'

plt.rcParams.update({'font.size': 9, 'axes.spines.top': False, 'axes.spines.right': False,
                     'savefig.bbox': 'tight', 'savefig.dpi': 200})


def load(name):
    return json.loads((RESULTS / f'{name}.json').read_text(encoding='utf-8'))


def series(name):
    frame = pd.read_csv(ROOT / 'data' / 'realAWSCloudwatch' / f'{name}.csv', parse_dates=['timestamp'])
    windows = [(pd.Timestamp(a), pd.Timestamp(b)) for a, b in WINDOWS[f'realAWSCloudwatch/{name}.csv']]
    return frame, windows


def short(metric):
    return metric.split('/')[-1].replace('.csv', '')


def data_overview():
    names = sorted(p.stem for p in (ROOT / 'data' / 'realAWSCloudwatch').glob('*.csv'))
    fig, axes = plt.subplots(6, 3, figsize=(10, 11))
    for axis, name in zip(axes.flat, names):
        frame, windows = series(name)
        for a, b in windows:
            axis.axvspan(a, b, color=SHADE, linewidth=0)
        axis.plot(frame['timestamp'], frame['value'], color=ROLLING, linewidth=.5)
        axis.set_title(name, fontsize=7.5)
        axis.tick_params(labelsize=6)
        axis.set_xticks([])
    axes.flat[-1].axis('off')
    axes.flat[-1].text(.05, .5, 'Shaded = labelled anomaly window\n(labels/combined_windows.json)\n\n'
                       '17 series, 5-minute samples,\n67,740 records, 30 windows', fontsize=8, va='center')
    fig.tight_layout()
    fig.savefig(OUT / 'data_overview.png')
    plt.close(fig)


def level_shift():
    frame, windows = series('rds_cpu_utilization_e47b3b')
    values = frame['value']
    cut = int(len(frame) * .15)
    mean, sd = values[:cut].mean(), values[:cut].std(ddof=0)
    prior = values.shift(1)  # the current value never enters its own baseline
    r_mean = prior.rolling(100, min_periods=20).mean()
    r_sd = prior.rolling(100, min_periods=20).std(ddof=0)
    fig, axes = plt.subplots(2, 1, figsize=(10, 5.2), sharex=True)
    for axis in axes:
        for a, b in windows:
            axis.axvspan(a, b, color=SHADE, linewidth=0)
        axis.axvspan(frame['timestamp'][0], frame['timestamp'][cut - 1], color='#e9ecef', linewidth=0)
        axis.plot(frame['timestamp'], values, color='black', linewidth=.5)
        axis.set_ylabel('CPU %')
    axes[0].axhspan(mean - 3 * sd, mean + 3 * sd, color=STATIC, alpha=.2)
    axes[0].set_title(f'Static Z-score: fixed band from the first 15% (mean {mean:.1f}, sd {sd:.1f}); '
                      'everything after the shift is flagged', fontsize=9)
    axes[1].fill_between(frame['timestamp'], r_mean - 3 * r_sd, r_mean + 3 * r_sd, color=ROLLING, alpha=.25, linewidth=0)
    axes[1].set_title('Rolling Z-score: band from the previous 100 values follows the new level', fontsize=9)
    axes[0].text(frame['timestamp'][cut // 2], values.max(), 'calibration', ha='center', va='top', fontsize=8, color=GREY)
    fig.tight_layout()
    fig.savefig(OUT / 'level_shift.png')
    plt.close(fig)


def quality_by_series():
    data = load('quality')['series']
    names = [short(m) for m in data]
    fig, axes = plt.subplots(1, 2, figsize=(10, 5.2), sharey=True)
    ypos = range(len(names))
    for axis, key, title in ((axes[0], 'false_alerts_per_1000', 'False alerts per 1,000 points (lower is better)'),
                             (axes[1], 'window_recall', 'Window recall (higher is better)')):
        for offset, det, color in ((-.2, 'static', STATIC), (.2, 'rolling', ROLLING)):
            vals = [data[m][det][key] for m in data]
            axis.barh([y + offset for y in ypos], [v or 0 for v in vals], height=.38, color=color, label=det)
            for y, v in zip(ypos, vals):
                if v is None:
                    axis.text(.01, y + offset, 'no labelled window', va='center', fontsize=6.5, color=GREY)
        axis.set_title(title, fontsize=9)
    axes[0].set_yticks(list(ypos), names, fontsize=7)
    axes[0].invert_yaxis()
    axes[0].legend(loc='lower right')
    fig.tight_layout()
    fig.savefig(OUT / 'quality_by_series.png')
    plt.close(fig)


def tradeoff():
    grid = load('sensitivity')['grid']
    fig, axis = plt.subplots(figsize=(7, 4.2))
    static = sorted((g for g in grid if g['history'] == 100), key=lambda g: g['threshold'])
    axis.plot([g['static_false_alerts_per_1000'] for g in static], [g['static_window_recall'] for g in static],
              'o-', color=STATIC, label='static')
    for g in static:
        axis.annotate(f"|z|≥{g['threshold']:g}", (g['static_false_alerts_per_1000'], g['static_window_recall']),
                      textcoords='offset points', xytext=(5, -10), fontsize=7, color=STATIC)
    for history, style in ((50, ':'), (100, '-'), (300, '--')):
        rows = sorted((g for g in grid if g['history'] == history), key=lambda g: g['threshold'])
        axis.plot([g['rolling_false_alerts_per_1000'] for g in rows], [g['rolling_window_recall'] for g in rows],
                  's' + style, color=ROLLING, label=f'rolling N={history}')
    axis.set_xlabel('False alerts per 1,000 points (left is better)')
    axis.set_ylabel('Window recall (up is better)')
    axis.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(OUT / 'tradeoff.png')
    plt.close(fig)


def tuning():
    data = load('tuning')
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    for history, style in ((50, ':'), (100, '-'), (300, '--')):
        rows = sorted((g for g in data['grid'] if g['history'] == history), key=lambda g: g['threshold'])
        axes[0].plot([g['threshold'] for g in rows], [g['tune']['rolling']['nab'] for g in rows], 's' + style,
                     color=ROLLING, label=f'rolling N={history}')
    chosen = data['chosen']['rolling']
    axes[0].annotate('chosen', (chosen['threshold'], data['compare']['rolling']['chosen']['tune']['nab']),
                     textcoords='offset points', xytext=(-60, 4), fontsize=8, color=ROLLING,
                     arrowprops=dict(arrowstyle='->', color=ROLLING))
    axes[0].axhline(0, color=GREY, linewidth=.8)
    axes[0].set_xlabel('Threshold |z|')
    axes[0].set_ylabel('NAB score on tuning half (9 series)')
    axes[0].set_title('Step 1: choose on the tuning half', fontsize=9)
    axes[0].legend(fontsize=7)
    test = data['compare']['rolling']
    labels = ['NAB score', 'Recall × 100', 'False alerts / 1,000']
    for shift, key, color, label in ((-.2, 'default', GREY, 'default (3, N=100)'),
                                     (.2, 'chosen', ROLLING, f"chosen ({chosen['threshold']:g}, N={chosen['history']})")):
        m = test[key]['test']
        vals = [m['nab'], 100 * m['recall'], m['false_alerts_per_1000']]
        axes[1].bar([i + shift for i in range(3)], vals, .38, color=color, label=label)
        for i, v in enumerate(vals):
            axes[1].text(i + shift, v, f'{v:.1f}', ha='center', va='bottom' if v >= 0 else 'top', fontsize=7)
    axes[1].axhline(0, color=GREY, linewidth=.8)
    axes[1].set_xticks(range(3), labels)
    axes[1].set_title('Step 2: test once on the held-out half (8 series)', fontsize=9)
    axes[1].legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(OUT / 'tuning.png')
    plt.close(fig)


def live():
    runs = load('live')['runs']
    fig, axis = plt.subplots(figsize=(7, 3.6))
    for r, color in zip(runs, (ROLLING, STATIC, '#2b8a3e')):
        batches = [b for b in r['lag'] if b['rows'] and b['ms']]
        axis.plot(range(len(batches)), [b['ms'] / 1000 for b in batches], color=color,
                  label=f"{r['target_rate']:,} records/s")
    axis.axhline(1, color=GREY, linestyle='--', linewidth=.8)
    axis.text(0, 1.04, 'trigger interval 1 s', color=GREY, fontsize=7.5)
    axis.set_xlabel('Micro-batch')
    axis.set_ylabel('Batch processing time (s)')
    axis.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(OUT / 'batch_duration.png')
    plt.close(fig)


if __name__ == '__main__':
    OUT.mkdir(exist_ok=True)
    for draw in (data_overview, level_shift, quality_by_series, tradeoff, tuning, live):
        draw()
        print('drew', draw.__name__)
