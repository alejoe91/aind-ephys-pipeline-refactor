#!/usr/bin/env python
# quality_control_collector step of the AIND ephys pipeline
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# Inputs are passed as arguments (staged by Nextflow in the task directory); outputs are written there.
import utils
import argparse
import sys
import re
import logging
import json
import shutil
import time
from pathlib import Path

import numpy as np

from aind_data_schema.core.quality_control import QualityControl


cli = argparse.ArgumentParser(description="quality_control_collector step of the AIND ephys pipeline")
cli.add_argument("--qc-json", dest="qc_json", nargs="+", required=True)
cli.add_argument("--qc-figures", dest="qc_figures", nargs="+", required=True)
cli.add_argument("--params", dest="params", required=True)   # this step's parameters (params.json written by the module): logging
cli.add_argument("--acquisition-name", dest="acquisition_name", default=None)   # the session's acquisition name in log-schema records (passed by the pipeline)
cli_args = cli.parse_args()

# Nextflow stages every input into the task directory; outputs are written there too
data_folder = Path(".")
results_folder = Path(".")


def run() -> None:
    t_qc_start_all = time.perf_counter()

    # setup logging before any other logging call
    with open(cli_args.params, "r") as f:
        full_params = json.load(f)
    utils.setup_logging(full_params.get("logging"), "QC collector", cli_args.acquisition_name)

    logging.info("\nEPHYS QC COLLECTION")
    # find quality_metrics JSON files among the --qc-json inputs
    # (never the task directory: the output quality_control.json is written there too)
    quality_control_json_files = [
        p for p in map(Path, cli_args.qc_json) if p.name.startswith("quality_control") and p.suffix == ".json"
    ]
    # this ensures that metrics are also sorted by recording name
    quality_control_json_files = sorted(quality_control_json_files)

    logging.info(f"Found {len(quality_control_json_files)} quality control files")
    main_qc = None

    recording_names = []
    all_metrics = []
    default_grouping = []
    recording_segments = []
    for quality_control_json_file in quality_control_json_files:
        # json file names are: quality_control_{recording_name}.json
        recording_name = "_".join(quality_control_json_file.name.split("_")[2:])[:-5]
        recording_names.append(recording_name)
        if "group" in recording_name:
            segment_str = recording_name.split("_")[-2]
        else:
            segment_str = recording_name.split("_")[-1]
        recording_segments.append(segment_str)

    drop_recording_segment = len(set(recording_segments)) == 1
    if drop_recording_segment:
        logging.info(
            "All recording segments are the same. Dropping recording segment from recording name."
        )

    allow_tag_failures = []
    for quality_control_json_file in quality_control_json_files:
        # load original QC to retrieve abbreviated recording name (default_grouping)
        recording_name = "_".join(quality_control_json_file.name.split("_")[2:])[:-5]
        with open(quality_control_json_file) as f:
            original_qc_data = json.load(f)
        original_qc = QualityControl(**original_qc_data)
        abbrv_recording_name = original_qc.metrics[0].tags["probe"]

        if drop_recording_segment:
            recording_str = f"_{recording_segments[0]}"
            new_recording_name = abbrv_recording_name.replace(recording_str, "")
        else:
            new_recording_name = abbrv_recording_name

        # copy figures
        input_figure_folder = data_folder / f"quality_control_{recording_name}"
        output_figure_folder = results_folder / "quality_control" / new_recording_name
        output_figure_folder.mkdir(parents=True, exist_ok=True)

        for fig_file in input_figure_folder.iterdir():
            if fig_file.suffix in [".png", ".pdf"]:
                shutil.copy(fig_file, output_figure_folder / fig_file.name)

        # read json and remap reference strings
        qc_json_str = json.dumps(json.load(open(quality_control_json_file)))
        qc_json_str = qc_json_str.replace(f"quality_control_{recording_name}", f"quality_control/{new_recording_name}")
        if drop_recording_segment:
            # replace all segment entries except when segment string is in a zarr paths
            qc_json_str = re.sub(rf"{re.escape(recording_str)}(?!(?:(?!/).)*\.zarr)", "", qc_json_str)

        # load qc and append evaluations
        qc = QualityControl(**json.loads(qc_json_str))
        all_metrics.extend(qc.metrics)
        allow_tag_failures.extend(qc.allow_tag_failures)

    # create main QC with all metrics and detault tags
    logging.info(
        f"\tCollected {len(all_metrics)} metrics for {len(default_grouping)} tags and {len(recording_names)} streams."
    )
    logging.info(f"\tTags allowed to fail: {allow_tag_failures}")

    main_qc = QualityControl(
        metrics=all_metrics,
        default_grouping=[("probe"), ("stage")],
        allow_tag_failures=allow_tag_failures
    )
    
    main_qc.write_standard_file(output_directory=results_folder)

    t_qc_end_all = time.perf_counter()
    elapsed_time_qc_all = np.round(t_qc_end_all - t_qc_start_all, 2)

    logging.info(f"EPHYS QC COLLECTION time: {elapsed_time_qc_all}s")
    


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/utils.py, conf/base.config)
    utils.run(run)
