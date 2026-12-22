// The LFP of one stream (aind-ecephys-nwb), in parallel with the other streams: per recording segment, the
// stream's shanks recombined, filtered/resampled (or the LFP stream), re-referenced, subsampled and saved as a Zarr
process NWB_LFP {
    tag "${meta.id}"
    label 'process_high'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-nwb:1.5.3"

    input:
    // the stream's job_<recording>.json files (one per segment and shank) and the row's raw session (empty when read
    // in place)
    tuple val(meta), path(jobs), path(data, stageAs: 'ecephys_data/*')
    // the step's parameters: the JSON text of its params.json
    val(step_params)

    output:
    tuple val(meta), path('lfp_*.zarr', type: 'dir', arity: '1..*'), emit: lfp
    tuple val("${task.process}"), val('pynwb'), eval("python -c \"from importlib.metadata import version; print(version('pynwb'))\""), topic: versions, emit: versions_pynwb

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running nwb_lfp.py..."
    nwb_lfp.py \\
        --params params.json \\
        --job ${jobs} \\
        --n-jobs ${task.cpus} \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "lfp_${meta.id}.zarr"
    """
}
