#!/usr/bin/env python
# quality_control step of the AIND ephys pipeline
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# Inputs are passed as arguments (staged by Nextflow in the task directory); outputs are written there.
import exit_codes
import argparse
""" Quality control for ecephys pipeline """

import sys
import json
import numpy as np
import time
import logging
from pathlib import Path


import spikeinterface as si
import spikeinterface.preprocessing as spre

# AIND
from aind_data_schema.core.quality_control import QualityControl

from quality_control_qc_utils import (
    load_preprocessed_recording,
    recording_abbrv_name,
    generate_raw_qc,
    generate_unit_yield_qc,
    generate_firing_rate_qc,
    generate_curation_qc,
    generate_drift_qc,
    generate_event_qc,
)


def value(text):
    """A parameter value as given on the command line: null, true/false, a number, or text."""
    if text == "null":
        return None
    if text in ("true", "false"):
        return text == "true"
    for number in (int, float):
        try:
            return number(text)
        except ValueError:
            pass
    return text


cli = argparse.ArgumentParser(description="quality_control step of the AIND ephys pipeline")
cli.add_argument("--session", dest="session", required=True)
# the raw session (behavior files for the event metrics); missing when the streams are read in place by URI
cli.add_argument("--data", dest="data", required=True)
cli.add_argument("--job", dest="job", nargs="+", required=True)
# outputs of this job's steps (the job's own recording only)
cli.add_argument("--preprocessed", dest="preprocessed", nargs="*", default=[])
cli.add_argument("--motion", dest="motion", nargs="*", default=[])
cli.add_argument("--postprocessed", dest="postprocessed", nargs="*", default=[])
cli.add_argument("--spikesorted-motion", dest="spikesorted_motion", nargs="*", default=[])
cli.add_argument("--curation", dest="curation", nargs="*", default=[])
cli.add_argument("--unit-labels", dest="unit_labels", nargs="*", default=[])
cli.add_argument("--visualization", dest="visualization", nargs="*", default=[])
cli.add_argument("--data-process", dest="data_process", nargs="*", default=[])
# step parameters: one flag per value (defaults in nextflow.config)
cli.add_argument("--quality_control.compute_event_metrics", type=value, required=True)
cli.add_argument("--quality_control.min_duration_allow_failed", type=value, required=True)
cli.add_argument("--global_job_kwargs.chunk_duration", type=value, required=True)
cli.add_argument("--global_job_kwargs.progress_bar", type=value, required=True)
cli.add_argument("--global_job_kwargs.mp_context", type=value, required=True)
cli.add_argument("--n-jobs", dest="n_jobs", type=int, required=True)   # the task's CPUs (Nextflow task.cpus)
cli_args = cli.parse_args()

# Nextflow stages every input into the task directory; outputs are written there too
data_folder = Path(".")
results_folder = Path(".")


def run() -> None:
    """Entrypoint for the quality control step."""
    t_qc_start_all = time.perf_counter()

    args = vars(cli_args)
    COMPUTE_EVENT_METRIC = args["quality_control.compute_event_metrics"]
    MIN_DURATION_ALLOW_FAILED = float(args["quality_control.min_duration_allow_failed"])

    # setup logging before any other logging call
    logging.basicConfig(level="INFO", stream=sys.stdout, format="%(message)s")

    logging.info("Begin processing...", extra={"event_type": "stage_start"})

    # session folder staged with the inputs (e.g. ecephys_session)
    ecephys_folders = [
        p
        for p in map(Path, [cli_args.session])
        if p.is_dir() and ("ecephys" in p.name or "behavior" in p.name) and "sorted" not in p.name
    ]

    # exactly one session folder
    ecephys_folder = None
    if len(ecephys_folders) == 1:
        ecephys_folder = ecephys_folders[0]

    logging.info(f"Running Ephys QC with the following parameters:")
    logging.info(f"\tCOMPUTE EVENT METRICS: {COMPUTE_EVENT_METRIC}")
    logging.info(f"\tMIN DURATION ALLOW FAILED: {MIN_DURATION_ALLOW_FAILED}")

    # parallel jobs: the task's CPUs
    N_JOBS = cli_args.n_jobs
    global_job_kwargs = {key: args[f"global_job_kwargs.{key}"] for key in ("chunk_duration", "progress_bar", "mp_context")}
    job_kwargs = {**global_job_kwargs, "n_jobs": N_JOBS}
    si.set_global_job_kwargs(**job_kwargs)

    # this job's processed outputs (preprocessed_<rec>, postprocessed_<rec>.zarr, ...) are staged in the task directory
    if cli_args.postprocessed or cli_args.preprocessed:
        ecephys_sorted_folder = data_folder
    else:
        logging.info(
            "Sorted folder not found and required for Processed Evaluations. "
            "Only Raw evaluations will be computed"
        )
        ecephys_sorted_folder = None

    job_json_files = [p for p in map(Path, cli_args.job) if p.suffix == ".json" and "job" in p.name]
    job_dicts = []
    for job_json_file in job_json_files:
        with open(job_json_file) as f:
            job_dict = json.load(f)
        job_dicts.append(job_dict)
    logging.info(f"Found {len(job_dicts)} JSON job files")

    processing = None
    visualization_output = None
    channel_labels_by_recording = {}
    if ecephys_sorted_folder is not None:
        # channel labels of this job's recording, from its preprocessing data process
        for p in map(Path, cli_args.data_process):
            if p.name.startswith("data_process_preprocessing_") and p.suffix == ".json":
                channel_labels = json.loads(p.read_text()).get("output_parameters", {}).get("channel_labels")
                if channel_labels is not None:
                    channel_labels_by_recording[p.stem[len("data_process_preprocessing_"):]] = np.array(channel_labels)

        # visualization links of this job's recording, as in the results collector's visualization_output.json
        visualization_json_files = [
            p
            for p in map(Path, cli_args.visualization)
            if "visualization_" in p.name and p.name.endswith(".json") and "data_process" not in p.name
        ]
        if len(visualization_json_files) > 0:
            visualization_output = {}
            for visualization_json_file in visualization_json_files:
                viz_recording_name = visualization_json_file.name[len("visualization_") : len(visualization_json_file.name) - 5]
                with open(visualization_json_file) as f:
                    visualization_output[viz_recording_name] = json.load(f)

    event_dict = None
    if ecephys_folder is not None:
        # used to disambiguate multiple behavior JSON files
        data_description_json = ecephys_folder / "data_description.json"
        asset_name = "undefined"
        if data_description_json.is_file():
            with open(data_description_json, "r") as f:
                data_description = json.load(f)
            asset_name = data_description["name"]

        # the behavior folder of the staged raw session (its contents, or the session folder itself)
        raw_folder = Path(cli_args.data)
        behavior_folders = [*raw_folder.glob("behavior"), *raw_folder.glob("*/behavior")]
        harp_folder = [p for behavior_folder in behavior_folders for p in behavior_folder.glob("**/raw.harp")]
        if len(harp_folder) == 1:
            harp_folder = harp_folder[0]
            logging.info("Harp folder found")
            event_json_files = [p for p in harp_folder.parent.iterdir() if p.suffix == ".json"]
            event_json_file = None
            if len(event_json_files) == 1:
                event_json_file = event_json_files[0]
            elif len(event_json_files) > 1:
                logging.info(f"Found {len(event_json_files)} JSON files in behavior folder. Determining behavior file by name")
                # the JSON file should start with {subject_id}_{date}
                if asset_name != "undefined":
                    subject_date_str = "_".join(asset_name.split("_")[1:-1])
                    for json_file in event_json_files:
                        if json_file.name.startswith(subject_date_str):
                            event_json_file = json_file
                            break
            if event_json_file is not None:
                with open(event_json_file) as f:
                    event_dict = json.load(f)

    if event_dict is None:
        logging.info("Events from HARP not found. Trigger event metrics will not be generated.")

    # look for JSON files or loop through preprocessed
    recording_names = [jd["recording_name"] for jd in job_dicts]
    for job_dict in job_dicts:
        all_metrics = []
        recording_name = job_dict["recording_name"]
        recording = exit_codes.retry_transient(si.load, job_dict["recording_dict"], base_folder=data_folder)
        skip_times = job_dict.get("skip_times", False)
        if skip_times:
            logging.info(f"Resetting times for {recording_name}")
            recording.reset_times()
        if recording.get_dtype().kind == "u":
            logging.info(
                f"Recording has unsigned integer dtype {recording.get_dtype()}. "
                "Converting to signed integer."
            )
            recording = spre.unsigned_to_signed(recording)
        recording_lfp_dict = job_dict.get("recording_lfp_dict")
        if recording_lfp_dict is not None:
            recording_lfp = exit_codes.retry_transient(si.load, recording_lfp_dict, base_folder=data_folder)
            if skip_times:
                recording_lfp.reset_times()
            if recording_lfp.get_dtype().kind == "u":
                logging.info(
                    f"Recording LFP has unsigned integer dtype {recording_lfp.get_dtype()}. "
                    "Converting to signed integer."
                )
                recording_lfp = spre.unsigned_to_signed(recording_lfp)
        else:
            recording_lfp = None
        session_name = job_dict["session_name"]
        logging.info(f"Recording {recording_name}")
        recording_preprocessed = None
        if ecephys_sorted_folder is not None:
            preprocessed_json_file = ecephys_sorted_folder / f"preprocessed_{recording_name}.json"
            # paths in the preprocessed JSON are relative to the task directory, where the session is staged
            base_folder = data_folder
            recording_preprocessed = load_preprocessed_recording(
                preprocessed_json_file, session_name, ecephys_folder, base_folder
            )
            if recording_preprocessed is not None and skip_times:
                recording_preprocessed.reset_times()

            sorting_analyzer = None
            # the analyzer is read in place from its location (S3 URI or path; not staged into the task)
            analyzers = {p.rstrip("/").rsplit("/", 1)[-1]: p.rstrip("/") for p in cli_args.postprocessed}
            postprocessed_folder_zarr = analyzers.get(f"postprocessed_{recording_name}.zarr")
            if postprocessed_folder_zarr is not None:
                try:
                    sorting_analyzer = exit_codes.retry_transient(si.load, postprocessed_folder_zarr, load_extensions=False)
                except Exception as e:
                    exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
                    # a job skipped in preprocessing or sorting has a placeholder instead of an analyzer
                    logging.info(f"\tNo sorting analyzer for {recording_name} (skipped). Only raw evaluations")
            if recording_preprocessed is not None and sorting_analyzer is not None:
                sorting_analyzer.set_temporary_recording(recording_preprocessed)

        quality_control_fig_folder = results_folder / f"quality_control_{recording_name}"
        
        metrics_raw = generate_raw_qc(
            recording,
            recording_name,
            quality_control_fig_folder,
            relative_to=results_folder,
            recording_lfp=recording_lfp,
            recording_preprocessed=recording_preprocessed,
            processing=processing,
            visualization_output=visualization_output,
            channel_labels=channel_labels_by_recording.get(recording_name),
        )
        all_metrics.extend(metrics_raw)

        if COMPUTE_EVENT_METRIC:
            metrics_event = generate_event_qc(
                recording,
                recording_name,
                quality_control_fig_folder,
                recording_preprocessed=recording_preprocessed,
                relative_to=results_folder,
                event_dict=event_dict,
                event_keys=["licktime", "optogeneticstime"],
            )
            all_metrics.extend(metrics_event)
        else:
            logging.info("Skipping computation of event metrics.")
        
        if ecephys_sorted_folder is not None:
            motion_path = ecephys_sorted_folder / f"motion_{recording_name}"
            motion_sorter_path = ecephys_sorted_folder / f"spikesortedmotion_{recording_name}"

            # open displacement arrays
            if not motion_path.is_dir():
                logging.info(f"\tMotion not found for {recording_name}")
            else:
                metrics_drift = generate_drift_qc(
                    recording,
                    recording_name,
                    output_qc_path=quality_control_fig_folder,
                    motion_path=motion_path,
                    motion_sorter_path=motion_sorter_path,
                    relative_to=results_folder,
                )
                all_metrics.extend(metrics_drift)
        
        if ecephys_sorted_folder is not None:
            if sorting_analyzer is not None and sorting_analyzer.has_extension("quality_metrics") \
                and sorting_analyzer.has_extension("template_metrics"):
                curation_json_file = ecephys_sorted_folder / f"curation_{recording_name}.json"
                if not curation_json_file.is_file():
                    curation_json_file = None
                unit_labels_file = ecephys_sorted_folder / f"unit_labels_{recording_name}.csv"
                unit_metrics = generate_unit_yield_qc(
                    sorting_analyzer,
                    recording_name,
                    quality_control_fig_folder,
                    relative_to=results_folder,
                    visualization_output=visualization_output,
                    curation_json_file=curation_json_file,
                )
                firing_rate_metrics = generate_firing_rate_qc(
                    sorting_analyzer,
                    recording_name,
                    quality_control_fig_folder,
                    relative_to=results_folder,
                )
                curation_metrics = generate_curation_qc(
                    sorting_analyzer,
                    recording_name,
                    quality_control_fig_folder,
                    relative_to=results_folder,
                    raw_recording=recording,
                    curation_json_file=curation_json_file,
                    # streaming (1.5.3 job_dispatch.streaming): the raw stream is read in place by URI
                    add_recording_path_to_link="://" not in json.dumps(job_dict["recording_dict"]),
                    unit_labels_file=unit_labels_file if unit_labels_file.is_file() else None,
                )
                all_metrics.extend(unit_metrics)
                all_metrics.extend(firing_rate_metrics)
                all_metrics.extend(curation_metrics)
            else:
                logging.info(f"\tQuality/Template metrics not found for {recording_name}. Skipping unit metrics.")

        # If recording is too short, allow tagged metrics to fail
        if recording.get_total_duration() < MIN_DURATION_ALLOW_FAILED:
            logging.info(
                f"Recording {recording_name} duration below {MIN_DURATION_ALLOW_FAILED}. "
                f"Adding it to allow_tag_failures."
            )
            allow_tag_failures = [recording_abbrv_name(recording_name)]
        else:
            allow_tag_failures = []

        # make quality control with metric types as groups
        # probe/streams are added at aggregation
        quality_control = QualityControl(
            metrics=all_metrics,
            default_grouping=("stage", "probe"),
            allow_tag_failures=allow_tag_failures
        )
        quality_control.write_standard_file(output_directory=results_folder, suffix=f"_{recording_name}.json")

    t_qc_end_all = time.perf_counter()
    elapsed_time_qc_all = np.round(t_qc_end_all - t_qc_start_all, 2)

    logging.info(f"EPHYS QC time: {elapsed_time_qc_all}s")
    logging.info("Pipeline stage completed", extra={"event_type": "stage_complete"})


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/exit_codes.py, conf/base.config)
    exit_codes.run(run)
