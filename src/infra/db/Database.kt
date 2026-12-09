package robust.infra.db

import arrow.core.Either
import arrow.core.raise.Raise
import arrow.core.raise.either
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import javax.sql.DataSource

/**
 * A transaction handle. It is passed around as a *context parameter*, so any function
 * declared `context(tx: Tx)` can only be called inside a transaction - the compiler
 * enforces the unit of work.
 */
class Tx(val connection: Connection)

/** Plain JDBC on a bounded IO dispatcher. No ORM: the SQL *is* the coordination protocol. */
class Database(
    private val dataSource: DataSource,
    parallelism: Int,
) {
    private val dispatcher: CoroutineDispatcher = Dispatchers.IO.limitedParallelism(parallelism)

    /** Runs [block] in one transaction; any exception rolls back and propagates (a defect). */
    suspend fun <A> transaction(block: context(Tx) () -> A): A = withContext(dispatcher) {
        dataSource.connection.use { connection ->
            connection.autoCommit = false
            try {
                val result = context(Tx(connection)) { block() }
                connection.commit()
                result
            } catch (t: Throwable) {
                connection.rollback()
                throw t
            }
        }
    }

    /**
     * Expected errors and transactions combined: raising an [E] rolls back and returns `Left`,
     * throwing rolls back and propagates. Success commits.
     */
    suspend fun <E, A> transact(block: context(Raise<E>, Tx) () -> A): Either<E, A> = withContext(dispatcher) {
        dataSource.connection.use { connection ->
            connection.autoCommit = false
            try {
                val tx = Tx(connection)
                val result = either<E, A> { context(this, tx) { block() } }
                if (result.isLeft()) connection.rollback() else connection.commit()
                result
            } catch (t: Throwable) {
                connection.rollback()
                throw t
            }
        }
    }
}

// ─────────────────────────── SQL helpers (need a Tx) ───────────────────────────

context(tx: Tx)
fun execute(sql: String, vararg params: Any?): Int =
    tx.connection.prepareStatement(sql).use { statement ->
        statement.bind(params)
        statement.executeUpdate()
    }

context(tx: Tx)
fun <A> query(sql: String, vararg params: Any?, map: (ResultSet) -> A): List<A> =
    tx.connection.prepareStatement(sql).use { statement ->
        statement.bind(params)
        statement.executeQuery().use { rs ->
            buildList { while (rs.next()) add(map(rs)) }
        }
    }

context(tx: Tx)
fun <A> queryOne(sql: String, vararg params: Any?, map: (ResultSet) -> A): A? =
    query(sql, *params, map = map).firstOrNull()

private fun PreparedStatement.bind(params: Array<out Any?>) {
    params.forEachIndexed { index, value ->
        when (value) {
            is Array<*> -> {
                val sqlType = when (value.firstOrNull()) {
                    is Long -> "bigint"
                    is Int -> "int"
                    else -> "text"
                }
                setArray(index + 1, connection.createArrayOf(sqlType, value))
            }
            else -> setObject(index + 1, value)
        }
    }
}

/** Postgres SQLSTATE 23505. */
fun SQLException.isUniqueViolation(): Boolean = sqlState == "23505"

/** Seconds as a double, for `make_interval(secs => ?)`. */
val kotlin.time.Duration.asSeconds: Double get() = inWholeMilliseconds / 1000.0
