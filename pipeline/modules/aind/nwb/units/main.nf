// Add the sorted units to the NWB files (aind-units-nwb), from each job's analyzer (read in place) and curation labels
process NWB_UNITS {
    tag "${meta.id}"
    label 'process_single_memory'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-nwb:1.5.3"

    input:
    // the row's metadata files, raw session and job files, its sorted jobs' analyzer locations (read in place, not
    // staged), every job's unit_labels_<recording>.csv and the row's NWB files
    tuple val(meta), path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*'), path(jobs), val(postprocessed), path(unit_labels), path(nwb, stageAs: 'nwb_ecephys/*')
    // the step's parameters: the JSON text of its params.json
    val(step_params)

    output:
    tuple val(meta), path('*.nwb'), emit: nwb
    tuple val(meta), path('error.txt', arity: '0..*'), emit: error
    tuple val("${task.process}"), val('pynwb'), eval("python -c \"from importlib.metadata import version; print(version('pynwb'))\""), topic: versions, emit: versions_pynwb

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    def postprocessed_arg = postprocessed ? "--postprocessed ${[postprocessed].flatten().collect { f -> "'${f}'" }.join(' ')}" : ''
    def unit_labels_arg = unit_labels ? "--unit-labels ${unit_labels}" : ''
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running nwb_units.py..."
    nwb_units.py \\
        --params params.json \\
        --session ecephys_session \\
        --job ${jobs} \\
        ${postprocessed_arg} \\
        ${unit_labels_arg} \\
        --nwb ${nwb} \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    touch ecephys_session_block0_recording1.nwb
    """
}
