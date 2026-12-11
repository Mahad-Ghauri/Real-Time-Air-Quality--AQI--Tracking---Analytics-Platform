"""Generate Jupyter notebooks from the pipeline scripts (cells split on '# %%').

The .py files in pipeline/ are the source of truth: they run with spark-submit
(run_all.sh) and the same code opens as notebooks in Jupyter.
Usage: python3 scripts/build_notebooks.py
"""
import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent
NAMES = {"stage3_prepare": "03_spark_preparation", "stage4_spark_sql": "04_spark_sql_queries",
         "stage5_mongodb": "05_mongodb", "stage6_mllib": "06_mllib"}


def cells(source: str):
    for block in re.split(r"^# %%", source, flags=re.M)[1:]:
        header, _, body = block.partition("\n")
        if header.strip().startswith("[markdown]"):
            text = "\n".join(l[2:] if l.startswith("# ") else l.lstrip("#") for l in body.strip().splitlines())
            yield {"cell_type": "markdown", "metadata": {}, "source": text}
        else:
            yield {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [],
                   "source": body.strip("\n")}


for py, nb in NAMES.items():
    src = (ROOT / "pipeline" / f"{py}.py").read_text()
    notebook = {"cells": list(cells(src)), "nbformat": 4, "nbformat_minor": 5,
                "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3"}}}
    (ROOT / "notebooks" / f"{nb}.ipynb").write_text(json.dumps(notebook, indent=1))
    print("wrote notebooks/%s.ipynb" % nb)
