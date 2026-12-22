package org.radarbase.keto

import org.radarbase.keto.radar.Ns

/**
 * A Keto object: [namespace] plus the ManagementPortal name of the entity as [id]. Sources are the exception:
 * use [sourceById] and [sourceByName], which keep MP source ids and source names apart.
 */
data class KetoObject(val namespace: String, val id: String) {
    companion object {
        /** The single object holding global roles. */
        val PLATFORM = KetoObject(Ns.PLATFORM, "radar")

        // A source name may equal another source's id, so the two key spaces must never meet.

        /** The `Source` object for an MP source id (UUID; tokens' `sources` claim, radar-gateway). */
        fun sourceById(sourceId: String) = KetoObject(Ns.SOURCE, "id:$sourceId")

        /** The `Source` object for an MP source name (what MP's SourceResource passes). */
        fun sourceByName(sourceName: String) = KetoObject(Ns.SOURCE, "name:$sourceName")
    }
}

/** A Keto subject set; [relation] `null` points at the object itself, as used by `traverse`. */
data class SubjectSet(val namespace: String, val id: String, val relation: String? = null)

/** A Keto relation tuple `obj#relation@subject`, with exactly one of [subjectId] and [subjectSet]. */
data class RelationTuple(
    val obj: KetoObject,
    val relation: String,
    val subjectId: String? = null,
    val subjectSet: SubjectSet? = null,
) {
    init {
        require((subjectId == null) != (subjectSet == null)) {
            "Relation tuple needs exactly one of subjectId and subjectSet"
        }
    }
}
