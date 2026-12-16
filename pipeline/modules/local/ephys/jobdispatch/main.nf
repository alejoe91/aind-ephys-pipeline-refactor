// One session (a sample sheet row): find its AP streams (and their LFP), slice them to the row's interval and split
// them into one job per recording segment and shank (job_<recording>.json; aind-ephys-job-dispatch). The workflow
// preprocesses each job in its own task.
process EPHYS_JOB_DISPATCH {
    tag "${meta.id}"
    label 'process_low'   // the timestamp check reads every stream's timestamps (1.5: 4 CPUs, 32 GB)

    input:
    // the row: its input type, the s3:// session read in place (AIND on S3, otherwise null), streams to skip, interval
    tuple val(meta), val(input_type), val(remote_path), val(skip_streams), val(start), val(end)
    path data, stageAs: 'ecephys_data/*'         // the raw session (staged; empty when its streams are read in place by URI)
    path session, stageAs: 'ecephys_session/*'   // the session's metadata files (data_description.json, ...)

    output:
    tuple val(meta), path('job_*.json', arity: '1..*'), emit: jobs

    script:
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running job_dispatch.py..."
    job_dispatch.py \\
        --input '${input_type}' \\
        --data ecephys_data \\
        --remote-path '${remote_path}' \\
        --session ecephys_session \\
        --skip-streams '${skip_streams}' \\
        --start '${start}' \\
        --end '${end}' \\
        --split_segments '${params.job_dispatch_split_segments}' \\
        --split_groups '${params.job_dispatch_split_groups}' \\
        --timestamps_strategy '${params.job_dispatch_timestamps_strategy}' \\
        --min_recording_duration '${params.job_dispatch_min_recording_duration}'

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    # two streams of two shanks, so the per-shank fan-out and the per-stream LFP are exercised
    for stream in ProbeA ProbeB; do
        touch job_${meta.id}-\${stream}_recording1_group0.json job_${meta.id}-\${stream}_recording1_group1.json
    done
    """
}
