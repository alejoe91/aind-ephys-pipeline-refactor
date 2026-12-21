// Write the NWB files (aind-ecephys-nwb): one per block/segment with all streams, the session metadata, the electrodes,
// raw data (write_raw) and the LFP computed per stream by NWB_LFP (read in place)
process NWB_ECEPHYS {
    tag "${meta.id}"
    label 'process_low'

    input:
    // the row's metadata files, raw session, job files and LFP Zarrs' locations (read in place, not staged)
    tuple val(meta), path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*'), path(jobs), val(lfp)
    val(step_params)    // the step's parameters: the JSON text of its params.json (workflows/aind_ephys.nf stepParams)

    output:
    tuple val(meta), path('*.nwb'), emit: nwb

    script:
    def lfp_arg = lfp ? "--lfp ${[lfp].flatten().collect { f -> "'${f}'" }.join(' ')}" : ''
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running nwb_ecephys.py..."
    nwb_ecephys.py \\
        --params params.json \\
        --session ecephys_session \\
        --job ${jobs} \\
        ${lfp_arg} \\
        --n-jobs ${task.cpus}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    touch ecephys_session_block0_recording1.nwb
    """
}
