#!/usr/bin/env python
# nwb_lfp step of the AIND ephys pipeline (from aind-ecephys-nwb)
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# The LFP of one stream, computed in parallel with the other streams: for each recording segment, the stream's
# shanks are recombined into the stream, its LFP is computed (filtered and resampled from the wide-band signal, or taken
# from the LFP stream; agar-probe re-reference, spatial subsampling, decimation, highpass) and saved as
# lfp_<block>_<stream>_<recording>.zarr with its timestamps. NWB_ECEPHYS writes these into the NWB files.
import exit_codes
import warnings

warnings.filterwarnings("ignore")

import argparse
import json
import logging
import sys
from pathlib import Path

import numpy as np
import zarr
import spikeinterface as si
import spikeinterface.preprocessing as spre

# filter and resample LFP (as in nwb_ecephys.py before this step existed)
lfp_margin_ms = 500
lfp_filter_kwargs = dict(freq_min=0.5, freq_max=500, margin_ms=lfp_margin_ms, ignore_low_freq_error=True)
lfp_sampling_rate = 2500
lfp_save_chunk_duration = "30s"
lfp_gap_tolerance_ms = 1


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


cli = argparse.ArgumentParser(description="nwb_lfp step of the AIND ephys pipeline", allow_abbrev=False)
cli.add_argument("--job", dest="job", nargs="+", required=True)   # the stream's job_<recording>.json files (all segments and shanks)
# step parameters (the nwb_ecephys section; defaults in nextflow.config)
cli.add_argument("--stub", type=value, required=True)
cli.add_argument("--stub_seconds", type=value, required=True)
cli.add_argument("--lfp_temporal_factor", type=value, required=True)
cli.add_argument("--lfp_spatial_factor", type=value, required=True)
cli.add_argument("--lfp_highpass_freq_min", type=value, required=True)
cli.add_argument("--surface_channel_agar_probes_indices", type=value, required=True)
cli.add_argument("--global_job_kwargs.chunk_duration", type=value, required=True)
cli.add_argument("--global_job_kwargs.progress_bar", type=value, required=True)
cli.add_argument("--global_job_kwargs.mp_context", type=value, required=True)
cli.add_argument("--n-jobs", dest="n_jobs", type=int, required=True)   # the task's CPUs (Nextflow task.cpus)
cli_args = cli.parse_args()

results_folder = Path(".")


def stream_recording_name(recording_name):
    """<block>_<stream>_<recording> of a job's recording name (without its _group<N> suffix)."""
    parts = recording_name.split("_")
    return "_".join(parts[:-1]) if "group" in parts[-1] else recording_name


def compute_lfp(recording, recording_lfp, probe_name, temporal_factor, spatial_factor, highpass_freq_min,
                surface_channel_agar_probes_indices):
    """
    The LFP of a stream, with the timestamps to set on it after saving ({segment_index: times}).

    recording: the stream (wide-band, shanks recombined); recording_lfp: its LFP stream, or None for a wide-band probe
    (then the LFP is filtered and resampled from it). This is the LFP code that nwb_ecephys.py ran inline.
    """
    lfp_times_to_set = {}
    if recording_lfp is None:
        # Wide-band recording: filter and resample LFP
        lfp_start_times = [recording.get_start_time(sg_idx) for sg_idx in range(recording.get_num_segments())]
        # Reset times to avoid resample issues with gaps etc.
        recording.reset_times()
        recording_lfp = spre.bandpass_filter(recording, **lfp_filter_kwargs)
        recording_lfp = spre.resample(recording_lfp, lfp_sampling_rate, gap_tolerance_ms=lfp_gap_tolerance_ms)
        recording_lfp = spre.astype(recording_lfp, dtype="int16")

        # there is a bug in with sample mismatches for the last chunk if num_samples not divisible by chunk_size
        # the workaround is to discard the last samples to make it "even"
        if recording.get_num_segments() == 1:
            recording_lfp = recording_lfp.frame_slice(
                start_frame=0,
                end_frame=int(recording_lfp.get_num_samples() // lfp_sampling_rate * lfp_sampling_rate),
            )
        # set times
        lfp_period = 1.0 / lfp_sampling_rate
        for sg_idx in range(recording.get_num_segments()):
            ts_lfp = (
                np.arange(recording_lfp.get_num_samples(sg_idx)) / recording_lfp.sampling_frequency
                + lfp_start_times[sg_idx]
                + lfp_period / 2
            )
            # set after saving: times on the recording get pickled to every worker
            lfp_times_to_set[sg_idx] = ts_lfp

    channel_ids = recording_lfp.get_channel_ids()
    # keep track of the group names, since some preprocessing steps (e.g. channel selection)
    # re-attach the probe and reset the "group" property
    lfp_group_names = dict(zip(channel_ids, recording_lfp.get_channel_groups()))

    # re-reference only for agar - subtract median of channels out of brain using surface channel index arg
    # similar processing to allensdk
    if surface_channel_agar_probes_indices:
        if isinstance(surface_channel_agar_probes_indices, dict) and probe_name in surface_channel_agar_probes_indices:
            logging.info(f"\t\tCommon median referencing for probe {probe_name}")
            surface_channel_index = surface_channel_agar_probes_indices[probe_name]
            # get indices of channels out of brain including surface channel
            reference_channel_ids = channel_ids[np.arange(surface_channel_index, len(channel_ids))]
            # common median reference to channels out of brain
            recording_lfp = spre.common_reference(recording_lfp, reference="global", ref_channel_ids=reference_channel_ids)
        else:
            logging.info(f"Could not find {probe_name} in surface channel dictionary")

    # spatial subsampling from allensdk - keep every nth channel
    if spatial_factor > 1:
        logging.info(f"\t\tSpatial subsampling factor: {spatial_factor}")
        recording_lfp = recording_lfp.select_channels(channel_ids[0 : len(channel_ids) : spatial_factor])

    # time subsampling/decimate
    if temporal_factor > 1:
        logging.info(f"\t\tTemporal subsampling factor: {temporal_factor}")
        recording_lfp_sub = spre.decimate(recording_lfp, temporal_factor)
        for sg_idx in range(recording.get_num_segments()):
            lfp_times = lfp_times_to_set.get(sg_idx)
            if lfp_times is None:
                lfp_times = recording_lfp.get_times(segment_index=sg_idx)
            lfp_times_to_set[sg_idx] = lfp_times[::temporal_factor]
        recording_lfp = recording_lfp_sub

    # high pass filter from allensdk
    if highpass_freq_min > 0:
        logging.info(f"\t\tHighpass filter frequency: {highpass_freq_min}")
        recording_lfp = spre.highpass_filter(
            recording_lfp,
            freq_min=highpass_freq_min,
            margin_ms=lfp_margin_ms,
            ignore_low_freq_error=True
        )

    # restore the original groups (channel selection resets them); NWB_ECEPHYS names them after the probe device
    recording_lfp.set_channel_groups([lfp_group_names[channel_id] for channel_id in recording_lfp.get_channel_ids()])
    return recording_lfp, lfp_times_to_set


def run() -> None:
    logging.basicConfig(level="INFO", stream=sys.stdout, format="%(message)s")
    args = vars(cli_args)
    global_job_kwargs = {key: args[f"global_job_kwargs.{key}"] for key in ("chunk_duration", "progress_bar", "mp_context")}
    si.set_global_job_kwargs(**{**global_job_kwargs, "n_jobs": cli_args.n_jobs})
    stub, stub_seconds = cli_args.stub, float(cli_args.stub_seconds)
    temporal_factor = int(cli_args.lfp_temporal_factor)
    spatial_factor = int(cli_args.lfp_spatial_factor)
    highpass_freq_min = float(cli_args.lfp_highpass_freq_min)

    job_dicts = []
    for job_file in map(Path, cli_args.job):
        with open(job_file) as f:
            job_dicts.append(json.load(f))

    # one LFP per stream and segment: the jobs of its shanks, in group order
    by_stream = {}
    for job_dict in sorted(job_dicts, key=lambda jd: jd["recording_name"]):
        by_stream.setdefault(stream_recording_name(job_dict["recording_name"]), []).append(job_dict)

    for name, stream_job_dicts in by_stream.items():
        logging.info(f"LFP of {name} ({len(stream_job_dicts)} job(s))")
        recordings, recordings_lfp = [], []
        for job_dict in stream_job_dicts:
            recording = exit_codes.retry_transient(si.load, job_dict["recording_dict"], base_folder=Path("."))
            skip_times = job_dict.get("skip_times", False)
            if skip_times:
                recording.reset_times()
            if recording.get_dtype().kind == "u":
                recording = spre.unsigned_to_signed(recording)
            recordings.append(recording)
            if "recording_lfp_dict" in job_dict:
                recording_lfp = exit_codes.retry_transient(si.load, job_dict["recording_lfp_dict"], base_folder=Path("."))
                if skip_times:
                    recording_lfp.reset_times()
                if recording_lfp.get_dtype().kind == "u":
                    recording_lfp = spre.unsigned_to_signed(recording_lfp)
                recordings_lfp.append(recording_lfp)

        # for multiple groups, aggregate channels
        recording = recordings[0]
        recording_lfp = recordings_lfp[0] if recordings_lfp else None
        if len(recordings) > 1:
            recording = si.aggregate_channels(recordings)
            if "aggregation_key" in recording.get_property_keys():
                recording.delete_property("aggregation_key")
            if recordings_lfp:
                recording_lfp = si.aggregate_channels(recordings_lfp)
                recording_lfp.annotate(probes_info=recordings_lfp[0].get_annotation("probes_info"))
                if "aggregation_key" in recording_lfp.get_property_keys():
                    recording_lfp.delete_property("aggregation_key")

        if stub:
            recording = recording.frame_slice(start_frame=0, end_frame=int(stub_seconds * recording.sampling_frequency))
            if recording_lfp is not None:
                recording_lfp = recording_lfp.frame_slice(
                    start_frame=0, end_frame=int(stub_seconds * recording_lfp.sampling_frequency)
                )

        probegroup = recording.get_probegroup()
        probe_name = probegroup.probes[0].name if probegroup is not None and len(probegroup.probes) == 1 else None
        recording_lfp, lfp_times_to_set = compute_lfp(
            recording, recording_lfp, probe_name, temporal_factor, spatial_factor, highpass_freq_min,
            cli_args.surface_channel_agar_probes_indices,
        )

        # saved compressed; the timestamps are added to the saved Zarr afterwards (times_seg<i>, read by SpikeInterface)
        lfp_folder = results_folder / f"lfp_{name}.zarr"
        logging.info(f"\tSaving {lfp_folder}: {recording_lfp}")
        recording_lfp.save(format="zarr", folder=lfp_folder, chunk_duration=lfp_save_chunk_duration, overwrite=True)
        if lfp_times_to_set:
            root = zarr.open(str(lfp_folder), mode="a")
            for sg_idx, ts_lfp in lfp_times_to_set.items():
                root.create_dataset(f"times_seg{sg_idx}", data=np.asarray(ts_lfp), overwrite=True)
            zarr.consolidate_metadata(str(lfp_folder))


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/exit_codes.py, conf/base.config)
    exit_codes.run(run)
