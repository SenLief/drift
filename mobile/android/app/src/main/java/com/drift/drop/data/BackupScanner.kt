package com.drift.drop.data

import android.content.Context
import android.net.Uri
import android.os.ParcelFileDescriptor
import android.provider.DocumentsContract
import android.provider.OpenableColumns
import androidx.documentfile.provider.DocumentFile
import java.io.File
import java.io.FileOutputStream
import java.util.UUID

data class BackupCandidate(
    val stableId: String,
    val uri: Uri,
    val relPath: String,
    val displayName: String,
    val size: Long,
    val modTimeSec: Long,
)

data class BackupScanResult(
    val scanned: Int,
    val skippedLocal: Int,
    val candidates: List<BackupCandidate>,
    val maxWatermarkSec: Long,
    val scanMs: Long,
)

data class PreparedBackupBatch(
    val items: List<SendFileItemDto>,
    val byRelPath: Map<String, BackupCandidate>,
    val cleanupTempFiles: () -> Unit,
)

/**
 * Unified fast incremental scanner for Android standalone backup tasks:
 * - ALBUM: delegates to PhotoScanner MediaStore SQL watermark queries
 * - FOLDER: direct single-cursor-per-directory DocumentsContract traversal (10x+ faster than DocumentFile.listFiles)
 * - PICKED_MEDIA: inspects user-selected persisted URIs with filename collision deduplication
 */
object BackupScanner {

    private val IGNORED_DIR_NAMES = setOf(
        ".git",
        ".svn",
        ".hg",
        ".drift-versions",
        ".Trash",
        ".thumbnails",
        "node_modules",
        "__pycache__",
        ".DS_Store",
    )

    fun resolveFolderLabel(context: Context, treeUri: Uri): String {
        val doc = runCatching { DocumentFile.fromTreeUri(context, treeUri) }.getOrNull()
        val name = doc?.name?.trim().orEmpty()
        if (name.isNotBlank()) return name
        val docId = runCatching { DocumentsContract.getTreeDocumentId(treeUri) }.getOrNull().orEmpty()
        return docId.substringAfterLast(':').substringAfterLast('/').ifBlank { "文件夹" }
    }

    fun inspectPickedUris(context: Context, uris: List<Uri>): List<PickedMediaEntry> {
        val resolver = context.contentResolver
        val out = mutableListOf<PickedMediaEntry>()
        for (uri in uris) {
            var name = ""
            var size = 0L
            var modSec = 0L
            runCatching {
                resolver.query(
                    uri,
                    arrayOf(
                        OpenableColumns.DISPLAY_NAME,
                        OpenableColumns.SIZE,
                        DocumentsContract.Document.COLUMN_LAST_MODIFIED,
                    ),
                    null,
                    null,
                    null,
                )?.use { cursor ->
                    if (cursor.moveToFirst()) {
                        val nameIdx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                        val sizeIdx = cursor.getColumnIndex(OpenableColumns.SIZE)
                        val modIdx = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_LAST_MODIFIED)
                        if (nameIdx >= 0 && !cursor.isNull(nameIdx)) {
                            name = cursor.getString(nameIdx).orEmpty()
                        }
                        if (sizeIdx >= 0 && !cursor.isNull(sizeIdx)) {
                            size = cursor.getLong(sizeIdx).coerceAtLeast(0L)
                        }
                        if (modIdx >= 0 && !cursor.isNull(modIdx)) {
                            modSec = (cursor.getLong(modIdx) / 1000L).coerceAtLeast(0L)
                        }
                    }
                }
            }
            if (name.isBlank()) {
                name = uri.lastPathSegment?.substringAfterLast('/')?.substringAfterLast(':').orEmpty()
                    .ifBlank { "media_${System.currentTimeMillis()}" }
            }
            if (size <= 0L) {
                runCatching {
                    resolver.openAssetFileDescriptor(uri, "r")?.use { afd ->
                        if (afd.length > 0L) size = afd.length
                    }
                }
            }
            out += PickedMediaEntry(
                uriString = uri.toString(),
                displayName = sanitizeSegment(name),
                size = size,
                modTimeSec = modSec,
            )
        }
        return out
    }

    fun scanTaskForTarget(
        context: Context,
        task: BackupTaskConfig,
        prevState: BackupTargetProgressState?,
        fullCheck: Boolean,
    ): BackupScanResult = when (task.sourceType) {
        BackupSourceType.ALBUM -> scanAlbum(context, task, prevState, fullCheck)
        BackupSourceType.FOLDER -> scanFolder(context, task, prevState, fullCheck)
        BackupSourceType.PICKED_MEDIA -> scanPickedMedia(context, task, prevState, fullCheck)
    }

    private fun scanAlbum(
        context: Context,
        task: BackupTaskConfig,
        prevState: BackupTargetProgressState?,
        fullCheck: Boolean,
    ): BackupScanResult {
        val sameScope = prevState != null &&
            prevState.selectedBuckets == task.selectedBuckets &&
            prevState.includeVideos == task.includeVideos
        val baseWatermark = if (sameScope) prevState?.watermarkSec ?: 0L else 0L
        val prevSizes = prevState?.backedUpFiles?.mapValues { (_, v) -> v.size }.orEmpty()
        val res = PhotoScanner.scanIncremental(
            context = context,
            selectedBuckets = task.selectedBuckets,
            includeVideos = task.includeVideos,
            watermarkSec = baseWatermark,
            backedUpIds = prevSizes,
            fullCheck = fullCheck,
        )
        return BackupScanResult(
            scanned = res.scanned,
            skippedLocal = res.skippedLocal,
            candidates = res.candidates.map { m ->
                BackupCandidate(
                    stableId = m.mediaId,
                    uri = m.uri,
                    relPath = m.relPath,
                    displayName = m.displayName,
                    size = m.size,
                    modTimeSec = m.modTimeSec,
                )
            },
            maxWatermarkSec = res.maxWatermarkSec,
            scanMs = res.scanMs,
        )
    }

    private fun scanFolder(
        context: Context,
        task: BackupTaskConfig,
        prevState: BackupTargetProgressState?,
        fullCheck: Boolean,
    ): BackupScanResult {
        val startMs = System.currentTimeMillis()
        if (task.folderUri.isBlank()) {
            throw IllegalStateException("未选择本地备份文件夹")
        }
        val treeUri = Uri.parse(task.folderUri)
        val rootDocId = DocumentsContract.getTreeDocumentId(treeUri)
            ?: throw IllegalStateException("文件夹授权无效，请重新选择文件夹")
        val sameFolder = prevState != null && prevState.folderUri == task.folderUri
        val prevMap = if (sameFolder) prevState?.backedUpFiles.orEmpty() else emptyMap()

        val resolver = context.contentResolver
        val projection = arrayOf(
            DocumentsContract.Document.COLUMN_DOCUMENT_ID,
            DocumentsContract.Document.COLUMN_DISPLAY_NAME,
            DocumentsContract.Document.COLUMN_MIME_TYPE,
            DocumentsContract.Document.COLUMN_SIZE,
            DocumentsContract.Document.COLUMN_LAST_MODIFIED,
        )

        var scanned = 0
        var skippedLocal = 0
        val candidates = mutableListOf<BackupCandidate>()
        val queue = ArrayDeque<Pair<String, String>>()
        queue.add(rootDocId to "")

        while (queue.isNotEmpty()) {
            val (dirDocId, relPrefix) = queue.removeFirst()
            val childrenUri = DocumentsContract.buildChildDocumentsUriUsingTree(treeUri, dirDocId)
            resolver.query(childrenUri, projection, null, null, null)?.use { cursor ->
                val idIdx = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_DOCUMENT_ID)
                val nameIdx = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_DISPLAY_NAME)
                val mimeIdx = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_MIME_TYPE)
                val sizeIdx = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_SIZE)
                val modIdx = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_LAST_MODIFIED)

                while (cursor.moveToNext()) {
                    val childId = if (idIdx >= 0 && !cursor.isNull(idIdx)) cursor.getString(idIdx) else continue
                    val rawName = if (nameIdx >= 0 && !cursor.isNull(nameIdx)) cursor.getString(nameIdx) else continue
                    if (rawName.isBlank()) continue
                    val mime = if (mimeIdx >= 0 && !cursor.isNull(mimeIdx)) cursor.getString(mimeIdx) else ""
                    val isDir = mime == DocumentsContract.Document.MIME_TYPE_DIR

                    if (isDir) {
                        if (rawName in IGNORED_DIR_NAMES) continue
                        val safeDir = sanitizeSegment(rawName)
                        val nextPrefix = if (relPrefix.isBlank()) safeDir else "$relPrefix/$safeDir"
                        queue.addLast(childId to nextPrefix)
                        continue
                    }

                    if (rawName == ".DS_Store" || rawName.endsWith(".drift-part")) continue
                    val safeName = sanitizeSegment(rawName)
                    val relPath = if (relPrefix.isBlank()) safeName else "$relPrefix/$safeName"
                    val size = if (sizeIdx >= 0 && !cursor.isNull(sizeIdx)) cursor.getLong(sizeIdx).coerceAtLeast(0L) else 0L
                    val modSec = if (modIdx >= 0 && !cursor.isNull(modIdx)) (cursor.getLong(modIdx) / 1000L).coerceAtLeast(0L) else 0L

                    scanned++
                    val prev = prevMap[relPath]
                    if (!fullCheck && prev != null && prev.size == size && (modSec == 0L || prev.modTimeSec == modSec)) {
                        skippedLocal++
                        continue
                    }

                    val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, childId)
                    candidates += BackupCandidate(
                        stableId = relPath,
                        uri = docUri,
                        relPath = relPath,
                        displayName = safeName,
                        size = size,
                        modTimeSec = modSec,
                    )
                }
            }
        }

        return BackupScanResult(
            scanned = scanned,
            skippedLocal = skippedLocal,
            candidates = candidates,
            maxWatermarkSec = 0L,
            scanMs = System.currentTimeMillis() - startMs,
        )
    }

    private fun scanPickedMedia(
        context: Context,
        task: BackupTaskConfig,
        prevState: BackupTargetProgressState?,
        fullCheck: Boolean,
    ): BackupScanResult {
        val startMs = System.currentTimeMillis()
        if (task.pickedItems.isEmpty()) {
            throw IllegalStateException("请先添加要备份的照片或视频")
        }
        val prevMap = prevState?.backedUpFiles.orEmpty()
        val resolver = context.contentResolver
        var scanned = 0
        var skippedLocal = 0
        val candidates = mutableListOf<BackupCandidate>()
        val usedRelPaths = mutableSetOf<String>()

        for (entry in task.pickedItems) {
            val uri = Uri.parse(entry.uriString)
            var name = entry.displayName
            var size = entry.size
            var modSec = entry.modTimeSec

            runCatching {
                resolver.query(
                    uri,
                    arrayOf(
                        OpenableColumns.DISPLAY_NAME,
                        OpenableColumns.SIZE,
                        DocumentsContract.Document.COLUMN_LAST_MODIFIED,
                    ),
                    null,
                    null,
                    null,
                )?.use { cursor ->
                    if (cursor.moveToFirst()) {
                        val nameIdx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                        val sizeIdx = cursor.getColumnIndex(OpenableColumns.SIZE)
                        val modIdx = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_LAST_MODIFIED)
                        if (nameIdx >= 0 && !cursor.isNull(nameIdx)) {
                            val queried = cursor.getString(nameIdx).orEmpty()
                            if (queried.isNotBlank()) name = sanitizeSegment(queried)
                        }
                        if (sizeIdx >= 0 && !cursor.isNull(sizeIdx)) {
                            size = cursor.getLong(sizeIdx).coerceAtLeast(0L)
                        }
                        if (modIdx >= 0 && !cursor.isNull(modIdx)) {
                            modSec = (cursor.getLong(modIdx) / 1000L).coerceAtLeast(0L)
                        }
                    }
                }
            }

            if (size <= 0L) {
                runCatching {
                    resolver.openAssetFileDescriptor(uri, "r")?.use { afd ->
                        if (afd.length > 0L) size = afd.length
                    }
                }
            }

            val uniqueRel = uniqueRelName(sanitizeSegment(name), usedRelPaths)
            scanned++
            val prev = prevMap[entry.uriString]
            if (!fullCheck && prev != null && prev.size == size && (modSec == 0L || prev.modTimeSec == 0L || prev.modTimeSec == modSec)) {
                skippedLocal++
                continue
            }

            candidates += BackupCandidate(
                stableId = entry.uriString,
                uri = uri,
                relPath = uniqueRel,
                displayName = uniqueRel,
                size = size,
                modTimeSec = modSec,
            )
        }

        return BackupScanResult(
            scanned = scanned,
            skippedLocal = skippedLocal,
            candidates = candidates,
            maxWatermarkSec = 0L,
            scanMs = System.currentTimeMillis() - startMs,
        )
    }

    /**
     * Prepares a batch of BackupCandidates using zero-copy detached POSIX FDs wherever supported,
     * falling back to temporary cache staging only for virtual/non-seekable SAF providers.
     */
    fun prepareBatch(context: Context, batch: List<BackupCandidate>): PreparedBackupBatch {
        val resolver = context.contentResolver
        val items = mutableListOf<SendFileItemDto>()
        val byRel = HashMap<String, BackupCandidate>(batch.size)
        val detachedFds = mutableListOf<Int>()
        val tempFiles = mutableListOf<File>()
        val stagingDir = File(context.cacheDir, "backup_staging")

        try {
            for (cand in batch) {
                var usedZeroCopy = false
                runCatching {
                    val pfd = resolver.openFileDescriptor(cand.uri, "r")
                    if (pfd != null) {
                        val statSize = pfd.statSize
                        if (statSize >= 0L) {
                            val fd = pfd.detachFd()
                            detachedFds += fd
                            items += SendFileItemDto(
                                fd = fd,
                                relPath = cand.relPath,
                                size = if (statSize > 0L) statSize else cand.size,
                                modTimeSec = cand.modTimeSec,
                            )
                            byRel[cand.relPath] = cand
                            usedZeroCopy = true
                        } else {
                            pfd.close()
                        }
                    }
                }

                if (!usedZeroCopy) {
                    stagingDir.mkdirs()
                    val staged = File(stagingDir, "${UUID.randomUUID()}_${cand.displayName}")
                    val copied = runCatching {
                        resolver.openInputStream(cand.uri)?.use { input ->
                            FileOutputStream(staged).use { output ->
                                input.copyTo(output, bufferSize = 64 * 1024)
                            }
                            true
                        } ?: false
                    }.getOrDefault(false)
                    if (!copied) {
                        runCatching { staged.delete() }
                        continue
                    }
                    tempFiles += staged
                    items += SendFileItemDto(
                        path = staged.absolutePath,
                        relPath = cand.relPath,
                        size = staged.length(),
                        modTimeSec = cand.modTimeSec,
                    )
                    byRel[cand.relPath] = cand
                }
            }
        } catch (t: Throwable) {
            for (fd in detachedFds) {
                runCatching { ParcelFileDescriptor.adoptFd(fd).close() }
            }
            for (f in tempFiles) {
                runCatching { f.delete() }
            }
            throw t
        }

        return PreparedBackupBatch(
            items = items,
            byRelPath = byRel,
            cleanupTempFiles = {
                for (f in tempFiles) {
                    runCatching { f.delete() }
                }
            },
        )
    }

    private fun uniqueRelName(baseName: String, used: MutableSet<String>): String {
        if (used.add(baseName)) return baseName
        val dot = baseName.lastIndexOf('.')
        val stem = if (dot > 0) baseName.substring(0, dot) else baseName
        val ext = if (dot > 0) baseName.substring(dot) else ""
        for (i in 1..9999) {
            val cand = "${stem}_$i$ext"
            if (used.add(cand)) return cand
        }
        val fallback = "${stem}_${System.currentTimeMillis()}$ext"
        used.add(fallback)
        return fallback
    }

    private fun sanitizeSegment(raw: String): String =
        raw.trim().replace('/', '_').replace('\\', '_').replace("\u0000", "").trimStart('.').ifBlank { "item" }
}
