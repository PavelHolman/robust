package robust

import java.net.InetAddress
import java.util.UUID
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/** All configuration comes from the environment, so every replica runs the same image. */
data class Config(
    val port: Int,
    /** Identity used as lease holder / queue claimer. Unique per process, never shared. */
    val nodeId: String,
    val db: DbConfig,
    val psp: PspConfig,
) {
    data class DbConfig(val url: String, val user: String, val password: String, val poolSize: Int)

    /** The fake payment provider is served by every node at /psp; the client may point anywhere. */
    data class PspConfig(val baseUrl: String, val failureRate: Double, val latency: Duration)

    companion object {
        fun fromEnv(env: Map<String, String> = System.getenv()): Config {
            val port = env["PORT"]?.toInt() ?: 8080
            val host = runCatching { InetAddress.getLocalHost().hostName }.getOrDefault("node")
            return Config(
                port = port,
                nodeId = env["NODE_ID"] ?: "$host:$port:${UUID.randomUUID().toString().take(8)}",
                db = DbConfig(
                    url = env["DB_URL"] ?: "jdbc:postgresql://localhost:5432/robust",
                    user = env["DB_USER"] ?: "robust",
                    password = env["DB_PASSWORD"] ?: "robust",
                    poolSize = env["DB_POOL_SIZE"]?.toInt() ?: 16,
                ),
                psp = PspConfig(
                    baseUrl = env["PSP_BASE_URL"] ?: "http://localhost:$port",
                    failureRate = env["PSP_FAILURE_RATE"]?.toDouble() ?: 0.3,
                    latency = (env["PSP_LATENCY_MS"]?.toLong() ?: 150).milliseconds,
                ),
            )
        }
    }
}
