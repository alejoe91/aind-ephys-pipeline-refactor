// Quality control per job (aind-ephys-processing-qc)
process EPHYS_QUALITYCONTROL {
    tag "${meta.id}"
    label 'process_medium'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-base:1.5.3"

    input:
    // this job's own outputs (one recording), joined by meta
    // the row's metadata files and raw session
    tuple val(meta), path(job), path(preprocessed), path(motion), val(postprocessed), path(spikesorted_motion), path(curation), path(unit_labels), path(visualization), path(data_process), path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*')
    // the step's parameters: the JSON text of its params.json
    val(step_params)

    output:
    tuple val(meta), path('quality_control_*.json'), emit: json
    tuple val(meta), path('quality_control_*', type: 'dir'), emit: figures
    tuple val("${task.process}"), val('spikeinterface'), eval("python -c \"from importlib.metadata import version; print(version('spikeinterface'))\""), topic: versions, emit: versions_spikeinterface

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    def preprocessed_arg = preprocessed ? "--preprocessed ${preprocessed}" : ''
    def motion_arg = motion ? "--motion ${motion}" : ''
    // the analyzer's location (read in place, not staged)
    def postprocessed_arg = postprocessed ? "--postprocessed '${postprocessed}'" : ''
    def spikesorted_motion_arg = spikesorted_motion ? "--spikesorted-motion ${spikesorted_motion}" : ''
    def curation_arg = curation ? "--curation ${curation}" : ''
    def unit_labels_arg = unit_labels ? "--unit-labels ${unit_labels}" : ''
    def visualization_arg = visualization ? "--visualization ${visualization}" : ''
    def data_process_arg = data_process ? "--data-process ${data_process}" : ''
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running quality_control.py..."
    quality_control.py \\
        --params params.json \\
        --session ecephys_session \\
        --data ecephys_data \\
        --job ${job} \\
        ${preprocessed_arg} \\
        ${motion_arg} \\
        ${postprocessed_arg} \\
        ${spikesorted_motion_arg} \\
        ${curation_arg} \\
        ${unit_labels_arg} \\
        ${visualization_arg} \\
        ${data_process_arg} \\
        --n-jobs ${task.cpus} \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "quality_control_${meta.id}"
    touch "quality_control_${meta.id}.json"
    """
}
