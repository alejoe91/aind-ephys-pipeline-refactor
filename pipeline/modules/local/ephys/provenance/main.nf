// Provenance: record the pipeline version, run settings and effective parameters
process EPHYS_PROVENANCE {
    tag "${meta.id}"
    label 'process_single'

    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-base:1.5.3"

    input:
    tuple val(meta), val(provenance_json)

    output:
    tuple val(meta), path('provenance.json'), emit: provenance


    script:
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > provenance.json <<'PROVENANCE_EOF'
${groovy.json.JsonOutput.prettyPrint(provenance_json)}
PROVENANCE_EOF
    """

    stub:
    """
    cat > provenance.json <<'PROVENANCE_EOF'
${groovy.json.JsonOutput.prettyPrint(provenance_json)}
PROVENANCE_EOF
    """
}
