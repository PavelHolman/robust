package robust

import arrow.fx.coroutines.resourceScope
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import robust.http.configureHttp

private val log = LoggerFactory.getLogger("robust")

/**
 * Every node is identical and stateless: start as many as you like against the same
 * Postgres. SIGTERM cancels the root job; Arrow's resourceScope then releases everything
 * in reverse order (HTTP server first, telemetry last).
 */
fun main(): Unit = runBlocking {
    val config = Config.fromEnv()
    val node = launch {
        resourceScope {
            val deps = dependencies(config)
            val _ = install({
                embeddedServer(Netty, port = config.port) { context(deps) { configureHttp() } }.start(wait = false)
            }) { server, _ -> server.stop(gracePeriodMillis = 1_000, timeoutMillis = 5_000) }
            log.info("Node {} is serving on port {}", config.nodeId, config.port)
            awaitCancellation()
        }
    }
    Runtime.getRuntime().addShutdownHook(Thread { runBlocking { node.cancelAndJoin() } })
    node.join()
}
