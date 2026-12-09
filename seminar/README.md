# Seminar and Spark-configuration work (Member 3)

Seminar topic: **Apache Spark Structured Streaming: Stateful Processing, Event-Time Windows, and Low-Latency Anomaly Detection**. It counts for 20% of the course grade. The deadline is **12/12/2026**: slides, documents and a link to the presentation video.

## Task status (from `BigData_261.xlsx`, sheet 03_Task_Tracker)

| ID | Task | Output | File | Status |
| --- | --- | --- | --- | --- |
| T03 | Learn Spark basics, draw the system diagram | Diagram and notes | [01_spark_basics_and_architecture.md](01_spark_basics_and_architecture.md) | Done |
| T07 | Explain time windows and how Spark remembers data | Seminar slides draft | [02_seminar_slides.md](02_seminar_slides.md), slides 5–10 | Done (draft) |
| T11 | Try different Spark settings, compare results | Comparison table | [03_spark_settings_comparison.md](03_spark_settings_comparison.md) + `settings` stage in `assess/run_assessment.py` | Part A measured; Part B code ready, **run pending** |
| T12 | Explain what the test results mean | Seminar draft | [04_results_interpretation.md](04_results_interpretation.md), slides 11–14 | Done (draft) |
| T15 | 3 intro slides and seminar outline | Presentation slides | Intro slides: `design/brief.pdf` (title, data sources, problem statement). Outline: below and the full deck | Done |
| After W4 | Seminar document and video | Final package | Deck + 04 document; video to record | To do |

## Seminar outline (15–20 minutes)

| Part | Slides | Minutes | Content |
| --- | --- | ---: | --- |
| Motivation | 1–3 | 2 | Batch vs stream; the problem: fast, accurate alerts on operational metrics |
| Engine model | 4 | 2 | Unbounded table, micro-batch, triggers, output modes |
| State | 5–6 | 4 | Why the rolling Z-score needs memory; state store, `applyInPandasWithState`, bounded state |
| Time | 7–9 | 4 | Event vs processing time; tumbling/sliding/session windows; watermark and late data |
| Fault tolerance | 10 | 2 | Checkpoint layout, exactly-once, our crash test |
| Case study and results | 11–14 | 5 | Pipeline, quality, latency/scalability, tuning knobs |
| Wrap-up | 15–16 | 1 | Takeaways, limitations, references |

## Final slide decks

- Mini-project deck (16 slides): https://claude.ai/artifact/FwETQT7QXo17zPew1pgCCz
- Seminar deck (21 slides): https://claude.ai/artifact/W71AG2cBRFw5voqrvzF9Cw

Both include speaker notes and can be downloaded as PPTX or PDF. Only the owner can open them until they are shared from the page's Share menu.

Exported PowerPoint copies (with speaker notes) are in this folder:

- [Mini-project_Real-Time_Anomaly_Detection_with_Spark_Structured_Streaming.pptx](Mini-project_Real-Time_Anomaly_Detection_with_Spark_Structured_Streaming.pptx)
- [Seminar_Apache_Spark_Structured_Streaming.pptx](Seminar_Apache_Spark_Structured_Streaming.pptx)

Before submitting, replace the demo video `[link]` on the last mini-project slide and the "[results pending]" note on seminar slide 19.

## How to export the draft Marp slides

The deck is in [Marp](https://marp.app/) Markdown, so the team can review it in Git.

```bash
npx @marp-team/marp-cli seminar/02_seminar_slides.md --pptx     # or --pdf
```

You can also open it in VS Code with the *Marp for VS Code* extension. After export, the slides can be restyled to match `design/brief.pdf`.

## Remaining checklist before 12/12/2026

- [ ] Run `assess/run_assessment.py settings` and `charts` (macOS/WSL2 with Java 17 and Docker), then fill the _pending_ cells in 03 and the note on slide 14.
- [ ] Export the deck to PPTX and apply the group template.
- [ ] Rehearse; record the seminar video (15–20 min) and upload it (unlisted link).
- [ ] Submit the slides, the document (01 + 04 merged into a PDF) and the video link.
