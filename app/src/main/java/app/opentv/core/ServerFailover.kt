/*
 * This file is part of OpenTV.
 * Copyright (C) 2026 The OpenTV Contributors
 * Licensed under the GNU General Public License v3.0 or later.
 */
package app.opentv.core

import android.content.Context
import android.content.SharedPreferences
import app.opentv.data.model.Source
import app.opentv.data.model.SourceKind
import app.opentv.data.repo.SourceRepository
import java.io.IOException
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.Interceptor
import okhttp3.Response

/**
 * Backup servers for a provider account.
 *
 * IPTV providers usually give one login several DNS names. The account's main address is
 * [Source.url]; the others are in [Source.backupUrls]. Every request the app makes — login,
 * catalogue, guide, and the stream itself — goes through [Interceptor], which:
 *
 *  - sends a request meant for any of an account's servers to the one currently *active*, and
 *  - when that server cannot be reached, or answers with a server error (5xx), tries the next
 *    one, and keeps the one that answered as the active server from then on.
 *
 * Servers are told apart by their origin (scheme, host and port). Rewriting a request swaps only
 * that, so a stream URL saved during a sync against one server plays from another.
 *
 * Which server is active is remembered across restarts, per account.
 */
object ServerFailover {

    /** One account's servers, in the order the user gave them; the main address first. */
    data class Group(val sourceId: Long, val servers: List<HttpUrl>)

    @Volatile private var groups: List<Group> = emptyList()

    private val _active = MutableStateFlow<Map<Long, Int>>(emptyMap())

    /** Index into each account's server list of the server in use. Absent means the first. */
    val active: StateFlow<Map<Long, Int>> = _active.asStateFlow()

    private var prefs: SharedPreferences? = null

    fun init(context: Context) {
        if (prefs != null) return
        prefs = context.applicationContext.getSharedPreferences("server_failover", Context.MODE_PRIVATE)
    }

    /** Re-reads the accounts. Called whenever the source table changes. */
    fun update(sources: List<Source>) {
        val next = sources.mapNotNull { source ->
            val servers = serversOf(source)
            if (servers.size < 2) null else Group(source.id, servers)
        }
        groups = next
        val stored = prefs
        _active.value = next.associate { group ->
            val saved = stored?.getInt(key(group.sourceId), 0) ?: 0
            group.sourceId to saved.coerceIn(0, group.servers.size - 1)
        }
    }

    /** Every server of [source], main address first, without duplicates. */
    fun serversOf(source: Source): List<HttpUrl> {
        if (source.kind == SourceKind.M3U && SourceRepository.isLocal(source.url)) return emptyList()
        return (listOf(source.url) + parseBackups(source.backupUrls))
            .mapNotNull { SourceRepository.normaliseUrl(it, source.kind).toHttpUrlOrNull() }
            .distinctBy { originOf(it) }
    }

    /** Splits the backup field: one address per line (commas and spaces also separate). */
    fun parseBackups(text: String?): List<String> =
        text.orEmpty()
            .split('\n', '\r', ',', ';', ' ', '\t')
            .map { it.trim() }
            .filter { it.isNotEmpty() }

    /** How many servers [sourceId] has (0 when it has no backups). */
    fun serverCount(sourceId: Long): Int = groups.firstOrNull { it.sourceId == sourceId }?.servers?.size ?: 0

    /** The server [sourceId] is using now, or null when it has no backups. */
    fun activeServer(sourceId: Long): HttpUrl? {
        val group = groups.firstOrNull { it.sourceId == sourceId } ?: return null
        return group.servers[activeIndex(group)]
    }

    /**
     * Moves [sourceId] to its next server by hand (the player's "Switch server").
     * Returns the server now in use, or null when the account has no backups.
     */
    fun switchToNext(sourceId: Long): HttpUrl? {
        val group = groups.firstOrNull { it.sourceId == sourceId } ?: return null
        val next = (activeIndex(group) + 1) % group.servers.size
        setActive(group.sourceId, next)
        return group.servers[next]
    }

    /** A server's origin as shown to the user: `host:port`. */
    fun label(url: HttpUrl): String =
        if (url.port == HttpUrl.defaultPort(url.scheme)) url.host else "${url.host}:${url.port}"

    // ---- internals -----------------------------------------------------------------------

    private fun key(sourceId: Long) = "active_$sourceId"

    private fun activeIndex(group: Group): Int =
        (_active.value[group.sourceId] ?: 0).coerceIn(0, group.servers.size - 1)

    private fun setActive(sourceId: Long, index: Int) {
        _active.value = _active.value + (sourceId to index)
        prefs?.edit()?.putInt(key(sourceId), index)?.apply()
    }

    private fun originOf(url: HttpUrl): String = "${url.scheme}://${url.host.lowercase()}:${url.port}"

    /** The account a request belongs to, by its origin. */
    private fun groupFor(url: HttpUrl): Group? {
        val origin = originOf(url)
        return groups.firstOrNull { group -> group.servers.any { originOf(it) == origin } }
    }

    private fun rebase(url: HttpUrl, server: HttpUrl): HttpUrl =
        url.newBuilder().scheme(server.scheme).host(server.host).port(server.port).build()

    /** A server error: the box is up but not serving. Worth trying another server. */
    private fun isServerFailure(code: Int): Boolean = code in 500..599

    /**
     * Added to the app's one HTTP client, so the player, the downloads and every API call
     * share it. A request for a server that is not part of any account passes through untouched.
     */
    object Interceptor : okhttp3.Interceptor {
        /** How long to wait for a connection before trying the next server. */
        private const val CONNECT_TIMEOUT_SECONDS = 8

        override fun intercept(chain: okhttp3.Interceptor.Chain): Response {
            val original = chain.request()
            val group = groupFor(original.url) ?: return chain.proceed(original)

            val count = group.servers.size
            val start = activeIndex(group)
            var lastError: IOException? = null
            for (attempt in 0 until count) {
                val index = (start + attempt) % count
                val request = original.newBuilder()
                    .url(rebase(original.url, group.servers[index]))
                    .build()
                val isLast = attempt == count - 1
                try {
                    val response = chain
                        .withConnectTimeout(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .proceed(request)
                    if (!isServerFailure(response.code)) {
                        if (index != start) setActive(group.sourceId, index)
                        return response
                    }
                    if (isLast) return response
                    response.close()
                } catch (e: IOException) {
                    if (chain.call().isCanceled()) throw e
                    lastError = e
                }
            }
            throw lastError ?: IOException("None of this provider's servers answered.")
        }
    }
}
