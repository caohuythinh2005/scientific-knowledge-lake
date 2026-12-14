# Scientific Knowledge Lake deliverables

- [Course project report](Scientific_Knowledge_Lake_Report.pdf). Editable source in [report](report/main.tex).
- [Defense slides](Scientific_Knowledge_Lake_Slides.pdf). Editable Beamer source in [slides](slides/main.tex).

Both documents are written in Vietnamese. Technical terms (Spark, Iceberg, snapshot, join,
shuffle, executor, partition, bucket, skew, salting, cohort, Bronze, Silver, Gold and similar)
stay in English, and numbers use the English format (`39.18 GB`, `143,539`). The cover
information comes from [thong_tin.md](thong_tin.md); edit
[shared/course_info.tex](shared/course_info.tex) to update it in both documents.

## Build

Run `./reports/build.sh` from the repository root. The build requires LuaLaTeX with
`luaotfload`, the TeX Gyre and Latin Modern fonts, the Vietnamese `babel` locale, Beamer,
PGF/TikZ, and the standard LaTeX report packages used in the sources. The script performs three
passes per document, fails on overfull boxes, missing glyphs or unresolved references, and keeps
the intermediate files outside this directory.

## Figures

[figures/](figures/) holds the evidence images used by the report and the slides
(`gke-topology.png`, `spark-dag.png`, `cloud-dashboard.png`, `cloud-benchmarks.png`,
`eda-years.png`). [figures/slides/make_charts.py](figures/slides/make_charts.py) regenerates the
slide charts from the reported medians. The shared architecture and Silver diagrams are editable
TikZ in [shared/figures.tex](shared/figures.tex).

The report keeps the A4 HUST course report layout and SoICT mark. The slides keep the HUST
Beamer theme with blue 16:9 artwork.
