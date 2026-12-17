package com.drift.drop.data

import android.content.ContentValues
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.os.ParcelFileDescriptor
import android.provider.MediaStore
import android.provider.OpenableColumns
import android.webkit.MimeTypeMap
import androidx.core.content.FileProvider
import androidx.documentfile.provider.DocumentFile
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.util.UUID

data class PreparedSendBatch(
    val items: List<SendFileItemDto>,
    val cleanupTempFiles: () -> Unit,
)

data class ExportedReceivedFile(
    val uriString: String,
    val mimeType: String,
    val savedLocation: String,
)

class FileStorageHelper(private val context: Context) {

    fun inspectUri(uri: Uri, relPrefix: String = ""): PendingSendItem? {
        val resolver = context.contentResolver
        var displayName = ""
        var size = -1L

        runCatching {
            resolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME, OpenableColumns.SIZE), null, null, null)
                ?.use { cursor ->
                    if (cursor.moveToFirst()) {
                        val nameIdx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                        val sizeIdx = cursor.getColumnIndex(OpenableColumns.SIZE)
                        if (nameIdx >= 0 && !cursor.isNull(nameIdx)) {
                            displayName = cursor.getString(nameIdx).orEmpty()
                        }
                        if (sizeIdx >= 0 && !cursor.isNull(sizeIdx)) {
                            size = cursor.getLong(sizeIdx)
                        }
                    }
                }
        }

        if (displayName.isBlank()) {
            displayName = uri.lastPathSegment?.substringAfterLast('/')?.ifBlank { null }
                ?: "file_${System.currentTimeMillis()}"
        }
        val safeName = sanitizeSegment(displayName)
        val relPath = if (relPrefix.isBlank()) safeName else "$relPrefix/$safeName"
        val mime = resolver.getType(uri) ?: guessMimeType(safeName)

        if (size < 0L) {
            runCatching {
                resolver.openAssetFileDescriptor(uri, "r")?.use { afd ->
                    if (afd.length >= 0) size = afd.length
                }
            }
        }

        return PendingSendItem(
            id = "${uri}_${UUID.randomUUID()}",
            uri = uri,
            displayName = safeName,
            relPath = relPath,
            size = maxOf(size, 0L),
            mimeType = mime,
        )
    }

    fun inspectDocumentTree(treeUri: Uri): List<PendingSendItem> {
        val root = DocumentFile.fromTreeUri(context, treeUri) ?: return emptyList()
        val rootName = sanitizeSegment(root.name ?: "folder")
        val results = mutableListOf<PendingSendItem>()
        walkDocumentFile(root, rootName, results)
        return results
    }

    private fun walkDocumentFile(dir: DocumentFile, prefix: String, out: MutableList<PendingSendItem>) {
        for (child in dir.listFiles()) {
            val childName = sanitizeSegment(child.name ?: continue)
            if (child.isDirectory) {
                walkDocumentFile(child, "$prefix/$childName", out)
            } else if (child.isFile) {
                val uri = child.uri
                out += PendingSendItem(
                    id = "${uri}_${UUID.randomUUID()}",
                    uri = uri,
                    displayName = childName,
                    relPath = "$prefix/$childName",
                    size = maxOf(child.length(), 0L),
                    mimeType = child.type ?: guessMimeType(childName),
                )
            }
        }
    }

    /**
     * Converts Android content:// URIs into zero-copy detached POSIX file descriptors
     * whenever the underlying provider supports direct stat/seek (local photos, videos, downloads).
     * Falls back to cache staging only for virtual/non-seekable cloud streams.
     */
    fun prepareSendBatch(pending: List<PendingSendItem>): PreparedSendBatch {
        val resolver = context.contentResolver
        val prepared = mutableListOf<SendFileItemDto>()
        val detachedFds = mutableListOf<Int>()
        val tempFiles = mutableListOf<File>()
        val stagingDir = File(context.cacheDir, "send_staging")

        try {
            for (item in pending) {
                var usedZeroCopy = false
                runCatching {
                    val pfd = resolver.openFileDescriptor(item.uri, "r")
                    if (pfd != null) {
                        val statSize = pfd.statSize
                        if (statSize >= 0L) {
                            val detachedFd = pfd.detachFd()
                            detachedFds += detachedFd
                            prepared += SendFileItemDto(
                                fd = detachedFd,
                                relPath = item.relPath,
                                size = statSize,
                            )
                            usedZeroCopy = true
                        } else {
                            pfd.close()
                        }
                    }
                }

                if (!usedZeroCopy) {
                    stagingDir.mkdirs()
                    val staged = File(stagingDir, "${UUID.randomUUID()}_${item.displayName}")
                    resolver.openInputStream(item.uri)?.use { input ->
                        FileOutputStream(staged).use { output ->
                            input.copyTo(output, bufferSize = 64 * 1024)
                        }
                    } ?: throw IllegalStateException("无法读取文件: ${item.displayName}")
                    tempFiles += staged
                    prepared += SendFileItemDto(
                        path = staged.absolutePath,
                        relPath = item.relPath,
                        size = staged.length(),
                    )
                }
            }
        } catch (t: Throwable) {
            // Release all already-detached FDs and temp staging files on partial failure to prevent leaks.
            for (fd in detachedFds) {
                runCatching { ParcelFileDescriptor.adoptFd(fd).close() }
            }
            for (f in tempFiles) {
                runCatching { f.delete() }
            }
            throw t
        }

        return PreparedSendBatch(
            items = prepared,
            cleanupTempFiles = {
                for (f in tempFiles) {
                    runCatching { f.delete() }
                }
            },
        )
    }

    /**
     * Sweeps orphaned cache send_staging files and stale .drift-part partials left over
     * from previous process kills so app storage never grows unbounded.
     */
    fun sweepOrphanTempFiles() {
        runCatching {
            val stagingDir = File(context.cacheDir, "send_staging")
            stagingDir.listFiles()?.forEach { runCatching { it.delete() } }
        }
        runCatching {
            val backupStagingDir = File(context.cacheDir, "backup_staging")
            backupStagingDir.listFiles()?.forEach { runCatching { it.delete() } }
        }
        runCatching {
            val cutoff = System.currentTimeMillis() - 2 * 60 * 60 * 1000L
            val incomingDir = File(context.filesDir, "incoming")
            incomingDir.walkBottomUp().forEach { f ->
                if (f.isFile && f.name.endsWith(".drift-part") && f.lastModified() < cutoff) {
                    runCatching { f.delete() }
                }
            }
        }
    }

    /**
     * Exports a completed file from the Go staging incoming/ directory into public
     * Downloads/DriftDrop (or MediaStore Pictures/Movies when saveMediaToGallery is enabled)
     * without requiring MANAGE_EXTERNAL_STORAGE.
     */
    fun exportReceivedFile(
        savedPath: String,
        relPath: String,
        fileName: String,
        saveMediaToGallery: Boolean,
    ): ExportedReceivedFile {
        val src = File(savedPath)
        val mime = guessMimeType(fileName)
        if (!src.exists()) {
            return ExportedReceivedFile("", mime, savedPath)
        }

        val subDir = relPath.substringBeforeLast('/', "").trim('/')

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            val isImage = mime.startsWith("image/")
            val isVideo = mime.startsWith("video/")

            val (collection, relativePath, label) = when {
                saveMediaToGallery && isImage -> Triple(
                    MediaStore.Images.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                    "${Environment.DIRECTORY_PICTURES}/DriftDrop",
                    "相册/DriftDrop",
                )
                saveMediaToGallery && isVideo -> Triple(
                    MediaStore.Video.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                    "${Environment.DIRECTORY_MOVIES}/DriftDrop",
                    "相册/DriftDrop",
                )
                else -> {
                    val rel = if (subDir.isBlank()) {
                        "${Environment.DIRECTORY_DOWNLOADS}/DriftDrop"
                    } else {
                        "${Environment.DIRECTORY_DOWNLOADS}/DriftDrop/$subDir"
                    }
                    Triple(
                        MediaStore.Downloads.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                        rel,
                        "Downloads/DriftDrop",
                    )
                }
            }

            val exportedUri = runCatching {
                val values = ContentValues().apply {
                    put(MediaStore.MediaColumns.DISPLAY_NAME, fileName)
                    put(MediaStore.MediaColumns.MIME_TYPE, mime)
                    put(MediaStore.MediaColumns.RELATIVE_PATH, relativePath)
                    put(MediaStore.MediaColumns.IS_PENDING, 1)
                }
                val resolver = context.contentResolver
                val uri = resolver.insert(collection, values) ?: return@runCatching null
                resolver.openOutputStream(uri)?.use { out ->
                    FileInputStream(src).use { input ->
                        input.copyTo(out, bufferSize = 64 * 1024)
                    }
                } ?: run {
                    resolver.delete(uri, null, null)
                    return@runCatching null
                }
                values.clear()
                values.put(MediaStore.MediaColumns.IS_PENDING, 0)
                resolver.update(uri, values, null, null)
                src.delete()
                uri
            }.getOrNull()

            if (exportedUri != null) {
                return ExportedReceivedFile(
                    uriString = exportedUri.toString(),
                    mimeType = mime,
                    savedLocation = label,
                )
            }
        }

        // Fallback for Android 8-9 or if MediaStore insert failed: keep in app external DriftDrop dir.
        val fallbackBase = File(context.getExternalFilesDir(Environment.DIRECTORY_DOWNLOADS) ?: context.filesDir, "DriftDrop")
        val targetDir = if (subDir.isBlank()) fallbackBase else File(fallbackBase, subDir)
        targetDir.mkdirs()
        val finalFile = uniqueSibling(File(targetDir, fileName))
        val moved = src.renameTo(finalFile)
        if (!moved) {
            src.copyTo(finalFile, overwrite = true)
            src.delete()
        }
        val uri = FileProvider.getUriForFile(context, "${context.packageName}.fileprovider", finalFile)
        return ExportedReceivedFile(
            uriString = uri.toString(),
            mimeType = mime,
            savedLocation = "DriftDrop",
        )
    }

    fun openFile(uriString: String, mimeType: String): Boolean {
        if (uriString.isBlank()) return false
        return runCatching {
            val intent = Intent(Intent.ACTION_VIEW).apply {
                setDataAndType(Uri.parse(uriString), mimeType.ifBlank { "*/*" })
                addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_ACTIVITY_NEW_TASK)
            }
            context.startActivity(intent)
            true
        }.getOrDefault(false)
    }

    fun openLocalFile(absPath: String): Boolean {
        val f = File(absPath)
        if (!f.isFile) return false
        val uri = runCatching {
            FileProvider.getUriForFile(context, "${context.packageName}.fileprovider", f)
        }.getOrNull() ?: return false
        return openFile(uri.toString(), guessMimeType(f.name))
    }

    fun shareLocalFile(absPath: String): Boolean {
        val f = File(absPath)
        if (!f.isFile) return false
        val uri = runCatching {
            FileProvider.getUriForFile(context, "${context.packageName}.fileprovider", f)
        }.getOrNull() ?: return false
        return shareFile(uri.toString(), guessMimeType(f.name))
    }

    /**
     * Copies a received backup file into a user-chosen SAF DocumentTree directory
     * (creating intermediate subdirectories as needed and replacing any existing file of the same name).
     */
    fun mirrorFileToDocumentTree(
        srcFile: File,
        relPath: String,
        treeUri: Uri,
        subRoot: String? = null,
    ): Boolean {
        if (!srcFile.isFile) return false
        return runCatching {
            var curDir = DocumentFile.fromTreeUri(context, treeUri) ?: return@runCatching false
            val segments = buildList {
                if (!subRoot.isNullOrBlank()) add(sanitizeSegment(subRoot))
                relPath.split('/').filter { it.isNotBlank() && it != "." && it != ".." }
                    .forEach { add(sanitizeSegment(it)) }
            }
            if (segments.isEmpty()) return@runCatching false
            for (i in 0 until segments.lastIndex) {
                val seg = segments[i]
                val existing = curDir.findFile(seg)
                curDir = if (existing != null && existing.isDirectory) {
                    existing
                } else {
                    curDir.createDirectory(seg) ?: return@runCatching false
                }
            }
            val fileName = segments.last()
            val mime = guessMimeType(fileName)
            curDir.findFile(fileName)?.let { prev ->
                if (prev.isFile) prev.delete()
            }
            val dst = curDir.createFile(mime, fileName) ?: return@runCatching false
            context.contentResolver.openOutputStream(dst.uri, "wt")?.use { out ->
                FileInputStream(srcFile).use { input ->
                    input.copyTo(out, bufferSize = 64 * 1024)
                }
            } ?: return@runCatching false
            true
        }.getOrDefault(false)
    }

    /**
     * Mirrors all non-internal files from srcDir into the user-chosen SAF DocumentTree.
     */
    fun mirrorDirectoryToDocumentTree(
        srcDir: File,
        treeUri: Uri,
        subRoot: String? = null,
    ): Int {
        if (!srcDir.isDirectory) return 0
        var count = 0
        srcDir.walkTopDown().forEach { f ->
            if (!f.isFile) return@forEach
            val rel = f.relativeTo(srcDir).invariantSeparatorsPath
            if (rel == ".drift-versions" || rel.startsWith(".drift-versions/") || f.name.endsWith(".drift-part")) {
                return@forEach
            }
            if (mirrorFileToDocumentTree(f, rel, treeUri, subRoot)) {
                count++
            }
        }
        return count
    }

    fun shareFile(uriString: String, mimeType: String): Boolean {
        if (uriString.isBlank()) return false
        return runCatching {
            val intent = Intent(Intent.ACTION_SEND).apply {
                type = mimeType.ifBlank { "*/*" }
                putExtra(Intent.EXTRA_STREAM, Uri.parse(uriString))
                addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
            }
            val chooser = Intent.createChooser(intent, "分享文件").apply {
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            }
            context.startActivity(chooser)
            true
        }.getOrDefault(false)
    }

    private fun uniqueSibling(dst: File): File {
        if (!dst.exists()) return dst
        val dot = dst.name.lastIndexOf('.')
        val stem = if (dot > 0) dst.name.substring(0, dot) else dst.name
        val ext = if (dot > 0) dst.name.substring(dot) else ""
        for (i in 1..9999) {
            val cand = File(dst.parentFile, "$stem ($i)$ext")
            if (!cand.exists()) return cand
        }
        return File(dst.parentFile, "${stem}_${System.currentTimeMillis()}$ext")
    }

    private fun sanitizeSegment(name: String): String =
        name.replace('/', '_').replace('\\', '_').replace('\u0000', '_').trim().ifBlank { "file" }

    private fun guessMimeType(name: String): String {
        val ext = name.substringAfterLast('.', "").lowercase()
        if (ext.isBlank()) return "application/octet-stream"
        return MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext) ?: "application/octet-stream"
    }
}
