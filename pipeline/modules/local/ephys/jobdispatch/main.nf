// One session (a sample sheet row): find its AP streams (and their LFP), slice them to the row's interval and split
// them into one job per recording segment and shank (job_<recording>.json; aind-ephys-job-dispatch). The workflow
// preprocesses each job in its own task.
process EPHYS_JOB_DISPATCH {
    tag "${meta.id}"
    label 'process_low'   // the timestamp check reads every stream's timestamps (1.5: 4 CPUs, 32 GB)

    input:
    // the row: its input type, the s3:// session read in place (AIND on S3, otherwise null), streams to skip, interval
    tuple val(meta), val(input_type), val(remote_path), val(skip_streams), val(start), val(end),
          path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*')   // the row's metadata files and raw session (empty when read in place by URI)
    val(step_params)    // the step's parameters: the JSON text of its params.json (workflows/aind_ephys.nf stepParams)

    output:
    tuple val(meta), path('job_*.json', arity: '1..*'), emit: jobs

    script:
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running job_dispatch.py..."
    job_dispatch.py \\
        --params params.json \\
        --input '${input_type}' \\
        --data ecephys_data \\
        --remote-path '${remote_path}' \\
        --session ecephys_session \\
        --skip-streams '${skip_streams}' \\
        --start '${start}' \\
        --end '${end}'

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
