package robust

import kotlinx.serialization.json.Json
import robust.infra.db.Database
import robust.infra.db.Notifications
import robust.infra.telemetry.Telemetry

/**
 * Dependency injection via context parameters.
 *
 * Infrastructure functions declare `context(app: AppContext)` and receive their
 * dependencies implicitly from the caller's context - no container, no reflection,
 * no globals. The composition root ([Dependencies]) implements this interface and
 * is brought into scope once with `context(deps) { ... }`. Tests can supply any
 * other implementation.
 */
interface AppContext {
    val config: Config
    val db: Database
    val telemetry: Telemetry
    val notifications: Notifications
}

/** Singleton pattern (the Kotlin way): one stateless, thread-safe JSON configuration. */
object AppJson {
    val json: Json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
        classDiscriminator = "type"
    }
}
