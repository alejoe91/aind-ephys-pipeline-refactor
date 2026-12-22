// Write the NWB files (aind-ecephys-nwb): one per block/segment with all streams, the session metadata, the electrodes,
// raw data (write_raw) and the LFP computed per stream by NWB_LFP (read in place)
process NWB_ECEPHYS {
    tag "${meta.id}"
    label 'process_low'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-nwb:1.5.3"

    input:
    // the row's metadata files, raw session, job files and LFP Zarrs' locations (read in place, not staged)
    tuple val(meta), path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*'), path(jobs), val(lfp)
    // the step's parameters: the JSON text of its params.json
    val(step_params)

    output:
    tuple val(meta), path('*.nwb'), emit: nwb
    tuple val("${task.process}"), val('pynwb'), eval("python -c \"from importlib.metadata import version; print(version('pynwb'))\""), topic: versions, emit: versions_pynwb

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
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
        --n-jobs ${task.cpus} \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    touch ecephys_session_block0_recording1.nwb
    """
}
