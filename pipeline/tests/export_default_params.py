#!/usr/bin/env python3
"""Export the pipeline's default step parameters (from nextflow.config) as JSON.

The output is a `-params-file`: every step parameter (flat, e.g. kilosort4_batch_size)
with its default. nextflow.config is the only source of the
defaults; this renders them with `nextflow config`, so Nextflow must be on PATH.

Usage:
    python tests/export_default_params.py [--profile <profile>] [-o defaults.json]
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PIPELINE = REPO_ROOT   # the pipeline is the repository root


def export_default_params(profile=None):
    """Return the step parameters as a dict, in the order of nextflow.config."""
    with open(os.path.join(PIPELINE, "nextflow_schema.json")) as f:
        schema = json.load(f)
    # every parameter of the schema's step groups (input and sorter are run settings, not step parameters)
    step_params = {name for group, d in schema["$defs"].items()
                   if group not in ("input_output_options", "pipeline_options") for name in d["properties"]}

    cmd = ["nextflow", "config", PIPELINE, "-output", "json"]
    if profile:
        cmd += ["-profile", profile]
    env = {k: v for k, v in os.environ.items() if k != "NXF_SYNTAX_PARSER"}
    # run from an empty directory: a nextflow.config in the launch directory would be loaded too
    with tempfile.TemporaryDirectory() as empty:
        out = subprocess.run(cmd, cwd=empty, env=env, capture_output=True, text=True, check=True).stdout
    # raw_decode: Nextflow may print warnings after the JSON
    params = json.JSONDecoder().raw_decode(out[out.index("{"):])[0]["params"]

    return {k: v for k, v in params.items() if k in step_params}   # nextflow.config order


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--profile", help="Nextflow profile whose params to render")
    parser.add_argument("-o", "--output", help="Output file (default: stdout)")
    args = parser.parse_args()

    text = json.dumps(export_default_params(args.profile), indent=4) + "\n"
    if args.output:
        with open(args.output, "w") as f:
            f.write(text)
    else:
        sys.stdout.write(text)


if __name__ == "__main__":
    main()
