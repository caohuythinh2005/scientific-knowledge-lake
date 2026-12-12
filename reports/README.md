# Scientific Knowledge Lake deliverables

- [Course project report](Scientific_Knowledge_Lake_Report.pdf). Editable source in [report](report/main.tex).
- [Defense slides](Scientific_Knowledge_Lake_Slides.pdf). Editable Beamer source in [slides](slides/main.tex).

Both documents are in English, with the official Vietnamese course title and the names from
[thong_tin.md](thong_tin.md). Edit [shared/course_info.tex](shared/course_info.tex) to update the
cover information in both documents.

## Build

Run `./reports/build.sh` from the repository root. The build requires LuaLaTeX with
`luaotfload`, the TeX Gyre and Latin Modern fonts, Beamer, PGF/TikZ, and the standard LaTeX
report packages used in the sources. The script performs three passes per document and keeps
the intermediate files outside this directory.

## Complete the draft

Search for `\Placeholder` and `\EvidenceImage` in the LaTeX sources. Numeric placeholders are
in the report's results chapter and the corresponding defense slides. Use matched run IDs and
timed Spark measurements. The local stretch results are sourced from
[the lab summary](../experiments/stretch/results/local-smoke.json).

Place the following images in [figures/](figures/) to replace the built-in image placeholders.
After adding them, rebuild the PDFs.

| Filename | What to capture |
|---|---|
| `gke-topology.png` | Node and pod inventory for the experiment session |
| `spark-dag.png` | Spark UI stage DAG and matched final physical plan |
| `cloud-dashboard.png` | Cloud Superset view using the OpenAlex Gold schema |
| `cloud-benchmarks.png` | Final matched comparison of runtime and shuffle or scan metrics |

The report retains the A4 HUST course report layout and SoICT mark from
`hust_deep_learning_2026`. The slides retain the FRC HUST Beamer theme with blue 16:9
artwork. The shared technical diagrams and Bloom scan chart are editable TikZ.
