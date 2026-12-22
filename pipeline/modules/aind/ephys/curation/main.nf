// QC thresholds and UnitRefine/Bombcell unit classification (aind-ephys-curation)
process EPHYS_CURATION {
    tag "${meta.id}"
    label 'process_single'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-base:1.5.3"

    input:
    // the analyzer's location (opened in place, not staged; the labels are written into it)
    tuple val(meta), val(postprocessed)
    // the step's parameters: the JSON text of its params.json
    val(step_params)

    output:
    // the job's curation, in one item: the unit labels, the curation summary and the curated sorting (+ curation.json)
    tuple val(meta), path('unit_labels_*.csv', arity: '0..*'), path('curation_*.json', arity: '0..*'), path('curated_*', type: 'dir', arity: '0..*'), emit: curated
    // the analyzer, with the unit labels written into it (published from here, once its labels are in)
    tuple val(meta), val(postprocessed), emit: analyzer
    tuple val(meta), path('unit_merges_*.json', arity: '0..*'), emit: merges
    tuple val(meta), path('{qc_*.npy,unit_classifier_*.csv}', arity: '0..*'), emit: mock
    // gathered by EPHYS_METADATA
    tuple val(meta), path('data_process_curation_*.json', arity: '0..*'), emit: data_process, topic: data_process
    tuple val("${task.process}"), val('spikeinterface'), eval("python -c \"from importlib.metadata import version; print(version('spikeinterface'))\""), topic: versions, emit: versions_spikeinterface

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

    echo "[${task.tag}] running curation.py..."
    curation.py \\
        --params params.json \\
        --postprocessed '${postprocessed}' \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "curated_${meta.id}"
    touch "curated_${meta.id}/curation.json" "unit_labels_${meta.id}.csv" "curation_${meta.id}.json" "unit_merges_${meta.id}.json" "data_process_curation_${meta.id}.json"
    """
}
