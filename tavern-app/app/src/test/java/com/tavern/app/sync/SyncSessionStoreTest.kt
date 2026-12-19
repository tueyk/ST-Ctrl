package com.tavern.app.sync

import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File

class SyncSessionStoreTest {

    private lateinit var dir: File
    private lateinit var store: SyncSessionStore

    @Before
    fun setUp() {
        dir = File.createTempFile("stctrl-session", "").let {
            it.delete()
            it.mkdirs()
            it
        }
        store = SyncSessionStore(dir)
    }

    @After
    fun tearDown() {
        dir.deleteRecursively()
    }

    @Test
    fun journalAndProgressRoundTrip() {
        val journal = SyncSessionStore.Journal(
            phase = SyncSessionStore.Phase.TRANSFERRING,
            action = SyncSessionStore.Action.DOWNLOAD,
            snapshotId = "s1",
            step = "transfer",
        )
        store.saveJournal(journal)
        val loaded = store.loadJournal()!!
        assertEquals(SyncSessionStore.Phase.TRANSFERRING, loaded.phase)
        assertEquals(SyncSessionStore.Action.DOWNLOAD, loaded.action)
        assertEquals("s1", loaded.snapshotId)
        assertEquals("transfer", loaded.step)

        val progress = SyncSessionStore.Progress(
            action = SyncSessionStore.Action.DOWNLOAD,
            targets = listOf(
                SyncSessionStore.Target("data/a", false, 0, null, 3, "abc")
            ),
            done = linkedMapOf("data/a" to SyncEntry("data/a", 3, 1, "abc")),
            deletions = listOf("data/old"),
            deleted = setOf("data/old"),
        )
        store.saveProgress(progress)
        val p = store.loadProgress()!!
        assertEquals(SyncSessionStore.Action.DOWNLOAD, p.action)
        assertEquals(1, p.targets.size)
        assertEquals("data/a", p.targets[0].key)
        assertEquals("abc", p.done["data/a"]?.sha256)
        assertEquals(listOf("data/old"), p.deletions)
        assertEquals(setOf("data/old"), p.deleted)

        store.clearJournal()
        store.clearProgress()
        assertNull(store.loadJournal())
        assertNull(store.loadProgress())
    }

    @Test
    fun phonePointerHandlesNull() {
        store.setPhoneCurrent("id1")
        assertEquals("id1", store.phoneCurrent())
        store.setPhoneCurrent(null)
        assertNull(store.phoneCurrent())
    }

    @Test
    fun cloudLedgerRoundTrip() {
        val baseline = JSONObject("{\"entries\":[],\"initialSyncDone\":true}")
        store.saveCloudStaging("attempt1", "attempt1", baseline)
        val staging = store.loadCloudStaging()!!
        assertEquals("attempt1", staging.getString("attemptId"))
        assertEquals("attempt1", staging.getString("sessionId"))
        assertTrue(staging.getJSONObject("actionBaseline").getBoolean("initialSyncDone"))

        store.saveCloudRetained("snap1", 123L, baseline)
        val retained = store.loadCloudRetained()!!
        assertEquals("snap1", retained.getString("snapshotId"))
        assertEquals(123L, retained.getLong("createdAt"))

        store.clearCloudStaging()
        store.clearCloudRetained()
        assertNull(store.loadCloudStaging())
        assertNull(store.loadCloudRetained())
    }
}
