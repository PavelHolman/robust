package robust.infra.eventstore

import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement
import robust.AppJson
import robust.infra.db.Tx
import robust.infra.db.execute
import robust.infra.db.query
import robust.infra.db.queryOne

@Serializable
data class StoredEvent(
    val globalPosition: Long,
    val streamId: String,
    val version: Int,
    val type: String,
    val payload: JsonElement,
    val recordedAt: String,
)

/** A writer that believed it was alone found someone else's events. Always a defect here. */
class ConcurrencyConflict(streamId: String, expected: Int, actual: Int) :
    IllegalStateException("Stream $streamId: expected version $expected but found $actual")

/**
 * Append-only event store on Postgres. `unique (stream_id, version)` is the last line of
 * defence for optimistic concurrency: even if two nodes somehow wrote the same stream at
 * once, at most one append of version N can commit.
 */
object EventStore {
    context(tx: Tx)
    fun currentVersion(streamId: String): Int =
        queryOne("select coalesce(max(version), 0) from events where stream_id = ?", streamId) { it.getInt(1) } ?: 0

    context(tx: Tx)
    fun <E> append(
        streamId: String,
        expectedVersion: Int,
        events: List<E>,
        serializer: KSerializer<E>,
        typeOf: (E) -> String,
    ): Int {
        val actual = currentVersion(streamId)
        if (actual != expectedVersion) throw ConcurrencyConflict(streamId, expectedVersion, actual)
        events.forEachIndexed { index, event ->
            execute(
                "insert into events (stream_id, version, type, payload) values (?, ?, ?, ?::jsonb)",
                streamId, expectedVersion + index + 1, typeOf(event), AppJson.json.encodeToString(serializer, event),
            )
        }
        return expectedVersion + events.size
    }

    context(tx: Tx)
    fun read(streamId: String, afterVersion: Int = 0): List<StoredEvent> =
        query(
            """
            select global_position, stream_id, version, type, payload::text, recorded_at::text
              from events where stream_id = ? and version > ? order by version
            """.trimIndent(),
            streamId, afterVersion,
        ) { rs ->
            StoredEvent(
                globalPosition = rs.getLong(1),
                streamId = rs.getString(2),
                version = rs.getInt(3),
                type = rs.getString(4),
                payload = AppJson.json.parseToJsonElement(rs.getString(5)),
                recordedAt = rs.getString(6),
            )
        }

    fun <E> decode(event: StoredEvent, serializer: KSerializer<E>): E =
        AppJson.json.decodeFromJsonElement(serializer, event.payload)
}
