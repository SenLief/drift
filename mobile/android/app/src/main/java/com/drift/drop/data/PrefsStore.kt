package com.drift.drop.data

import android.content.Context
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json

class PrefsStore(context: Context) {
    private val prefs = context.getSharedPreferences("drift_drop_prefs", Context.MODE_PRIVATE)
    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

    fun loadSettings(): AppSettings {
        val raw = prefs.getString(KEY_SETTINGS, null) ?: return AppSettings()
        return runCatching { json.decodeFromString<AppSettings>(raw) }.getOrDefault(AppSettings())
    }

    fun saveSettings(settings: AppSettings) {
        prefs.edit().putString(KEY_SETTINGS, json.encodeToString(settings)).apply()
    }

    fun loadSavedPeers(): List<SavedPeer> {
        val raw = prefs.getString(KEY_SAVED_PEERS, null) ?: return emptyList()
        return runCatching { json.decodeFromString<List<SavedPeer>>(raw) }.getOrDefault(emptyList())
    }

    fun saveSavedPeers(peers: List<SavedPeer>) {
        prefs.edit().putString(KEY_SAVED_PEERS, json.encodeToString(peers)).apply()
    }

    fun loadHistory(): List<TransferHistoryItem> {
        val raw = prefs.getString(KEY_HISTORY, null) ?: return emptyList()
        return runCatching { json.decodeFromString<List<TransferHistoryItem>>(raw) }.getOrDefault(emptyList())
    }

    fun saveHistory(items: List<TransferHistoryItem>) {
        val trimmed = items.take(MAX_HISTORY)
        prefs.edit().putString(KEY_HISTORY, json.encodeToString(trimmed)).apply()
    }

    companion object {
        private const val KEY_SETTINGS = "settings_json"
        private const val KEY_SAVED_PEERS = "saved_peers_json"
        private const val KEY_HISTORY = "history_json"
        private const val MAX_HISTORY = 100
    }
}
