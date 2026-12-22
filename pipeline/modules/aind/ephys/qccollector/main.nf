// Merge the QC results (aind-ephys-qc-collector)
process EPHYS_QCCOLLECTOR {
    tag "${meta.id}"
    label 'process_single'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-base:1.5.3"

    input:
    // the row's quality_control_<recording>.json files and folders
    tuple val(meta), path(qc_json), path(qc_figures)
    // the step's parameters: the JSON text of its params.json (only logging is read)
    val(step_params)

    output:
    tuple val(meta), path('quality_control.json'), emit: json
    tuple val(meta), path('quality_control', type: 'dir'), emit: figures
    tuple val("${task.process}"), val('aind-data-schema'), eval("python -c \"from importlib.metadata import version; print(version('aind-data-schema'))\""), topic: versions, emit: versions_aind_data_schema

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

    echo "[${task.tag}] running quality_control_collector.py..."
    quality_control_collector.py \\
        --params params.json \\
        --qc-json ${qc_json} \\
        --qc-figures ${qc_figures} \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir quality_control
    touch quality_control.json
    """
}
