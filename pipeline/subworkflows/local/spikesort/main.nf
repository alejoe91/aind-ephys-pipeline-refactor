//
// Spike sorting: one branch per sorter (each runs on every preprocessed job)
//
include { KILOSORT25_SPIKESORT     } from '../../../modules/local/kilosort25/spikesort'
include { KILOSORT4_SPIKESORT      } from '../../../modules/local/kilosort4/spikesort'
include { SPYKINGCIRCUS2_SPIKESORT } from '../../../modules/local/spykingcircus2/spikesort'
include { LUPIN_SPIKESORT          } from '../../../modules/local/lupin/spikesort'
include { DARTSORT_SPIKESORT       } from '../../../modules/local/dartsort/spikesort'

workflow SPIKESORT {

    take:
    sorter          // string: kilosort25 | kilosort4 | spykingcircus2 | lupin | dartsort
    ch_input        // channel: [ val(meta), path(preprocessed), path(binary), path(motion) ], one per job
    step_params     // string: the sorter's params.json (global_job_kwargs, preprocessing, spikesorting.sorter and .<sorter>)

    main:
    def ch_sorted = channel.empty()
    if( sorter == 'kilosort25' ) {
        KILOSORT25_SPIKESORT ( ch_input, step_params )
        ch_sorted = KILOSORT25_SPIKESORT.out.sorted
    }
    else if( sorter == 'kilosort4' ) {
        KILOSORT4_SPIKESORT ( ch_input, step_params )
        ch_sorted = KILOSORT4_SPIKESORT.out.sorted
    }
    else if( sorter == 'spykingcircus2' ) {
        SPYKINGCIRCUS2_SPIKESORT ( ch_input, step_params )
        ch_sorted = SPYKINGCIRCUS2_SPIKESORT.out.sorted
    }
    else if( sorter == 'lupin' ) {
        LUPIN_SPIKESORT ( ch_input, step_params )
        ch_sorted = LUPIN_SPIKESORT.out.sorted
    }
    else if( sorter == 'dartsort' ) {
        DARTSORT_SPIKESORT ( ch_input, step_params )
        ch_sorted = DARTSORT_SPIKESORT.out.sorted
    }
    else {
        error "Unsupported sorter: ${sorter}"
    }

    emit:
    sorted = ch_sorted   // channel: [ val(meta), path(spikesorted_<rec>), [ path(spikesortedmotion_<rec>) ] (kilosort4 only),
                         //            [ path(data_process_spikesorting_<rec>.json) ], val(status: 'ok' | 'skipped') ]
}
