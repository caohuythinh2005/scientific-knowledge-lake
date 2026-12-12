#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if ! kpsewhich luaotfload-main.lua >/dev/null; then
  local_tex="$root/../output/report-tex-runtime"
  if [[ ! -f "$local_tex/tex/luatex/luaotfload/luaotfload-main.lua" ]]; then
    printf '%s\n' 'LuaLaTeX requires luaotfload. Install the TeX Live LuaTeX package.' >&2
    exit 1
  fi
  export TEXMFHOME="$local_tex"
fi

build_dir=$(mktemp -d -t skl-hust-XXXXXX)
trap 'find "$build_dir" -depth -delete' EXIT

for document in report slides; do
  mkdir -p "$build_dir/$document"
  for pass in 1 2 3; do
    if ! (cd "$root/$document" && lualatex -interaction=nonstopmode -halt-on-error \
      "-output-directory=$build_dir/$document" main.tex > "$build_dir/$document/build.log" 2>&1); then
      tail -65 "$build_dir/$document/build.log" >&2
      exit 1
    fi
  done
  if grep -E 'Overfull|Missing character|undefined references|undefined citations' \
    "$build_dir/$document/main.log"; then
    printf 'Resolve the LaTeX warnings for %s before exporting.\n' "$document" >&2
    exit 1
  fi
done

cp "$build_dir/report/main.pdf" "$root/Scientific_Knowledge_Lake_Report.pdf"
cp "$build_dir/slides/main.pdf" "$root/Scientific_Knowledge_Lake_Slides.pdf"
printf '%s\n' 'Built Scientific_Knowledge_Lake_Report.pdf and Scientific_Knowledge_Lake_Slides.pdf.'
