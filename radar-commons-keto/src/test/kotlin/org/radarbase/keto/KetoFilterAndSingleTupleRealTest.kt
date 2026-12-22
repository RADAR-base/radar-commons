package org.radarbase.keto

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import org.radarbase.keto.radar.Ns
import org.testcontainers.DockerClientFactory
import java.util.concurrent.TimeUnit

/** Filtered listing, batch checks, subject-set checks and single-tuple writes against real Keto. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(value = 120, unit = TimeUnit.SECONDS)
internal class KetoFilterAndSingleTupleRealTest {
    private lateinit var keto: KetoContainer
    private lateinit var read: KetoReadClient
    private lateinit var write: KetoWriteClient

    // Names may include spaces, apostrophes and @.
    private val name = "O'Brien study @x"
    private val obj = KetoObject(Ns.PROJECT, name)

    @BeforeAll
    fun start() {
        assumeTrue(DockerClientFactory.instance().isDockerAvailable, "Docker unavailable")
        keto = KetoContainer().also { it.start() }
        read = KetoReadClient(keto.readUrl)
        write = KetoWriteClient(keto.writeUrl)
    }

    @AfterAll
    fun stop() {
        if (::keto.isInitialized) keto.stop()
    }

    @Test
    fun put_and_delete_change_exactly_one_tuple() = runBlocking {
        val admin = RelationTuple(obj, "admins", subjectId = "a+b@x.org")
        val other = RelationTuple(obj, "admins", subjectId = "other")
        val org = RelationTuple(obj, "organization", subjectSet = SubjectSet(Ns.ORGANIZATION, "org 1"))
        val org2 = RelationTuple(obj, "organization", subjectSet = SubjectSet(Ns.ORGANIZATION, "org 2"))
        listOf(admin, other, org, org2).forEach { write.put(it) }
        write.put(admin)
        assertEquals(setOf(admin, other, org, org2), read.list(obj))
        write.delete(admin)
        write.delete(org)
        assertEquals(setOf(other, org2), read.list(obj))
        write.delete(admin) // already gone
        write.delete(other)
        write.delete(org2)
        assertEquals(emptySet<RelationTuple>(), read.list(obj))
    }

    @Test
    fun list_filters_and_batch_check() = runBlocking {
        val direct = project("direct $name", setOf("carol"))
        val viaOrg = project("via org", emptySet(), "org c")
        val orgAdmin = RelationTuple(KetoObject(Ns.ORGANIZATION, "org c"), "admins", subjectId = "dave")
        write.patch(direct + viaOrg + orgAdmin, emptySet())

        assertEquals(
            setOf("direct $name"),
            read.list(Ns.PROJECT, subjectId = "carol").map { it.obj.id }.toSet(),
        )
        assertEquals(
            setOf("via org"),
            read.list(Ns.PROJECT, relation = "organization", subjectSet = SubjectSet(Ns.ORGANIZATION, "org c"))
                .map { it.obj.id }.toSet(),
        )
        assertTrue(read.check(KetoObject(Ns.PROJECT, "via org"), "organization", SubjectSet(Ns.ORGANIZATION, "org c")))
        assertFalse(read.check(KetoObject(Ns.PROJECT, "via org"), "organization", SubjectSet(Ns.ORGANIZATION, "x")))
        val objs = (1..12).map { KetoObject(Ns.PROJECT, "none$it") } + KetoObject(Ns.PROJECT, "via org")
        assertEquals(setOf(KetoObject(Ns.PROJECT, "via org")), read.batchCheck(objs, "PROJECT_READ", "dave"))
    }
}
