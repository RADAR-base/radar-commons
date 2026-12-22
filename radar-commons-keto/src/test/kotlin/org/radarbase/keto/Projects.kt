package org.radarbase.keto

import org.radarbase.keto.radar.Ns

/** The tuples of one project: its platform link, optionally its organization, and its admins. */
internal fun project(name: String, admins: Set<String>, organization: String? = null): Set<RelationTuple> {
    val obj = KetoObject(Ns.PROJECT, name)
    return buildSet {
        add(RelationTuple(obj, "platform", subjectSet = SubjectSet(Ns.PLATFORM, KetoObject.PLATFORM.id)))
        organization?.let { add(RelationTuple(obj, "organization", subjectSet = SubjectSet(Ns.ORGANIZATION, it))) }
        admins.forEach { add(RelationTuple(obj, "admins", subjectId = it)) }
    }
}
