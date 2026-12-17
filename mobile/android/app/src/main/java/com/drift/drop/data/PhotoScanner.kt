package com.drift.drop.data

import android.content.ContentUris
import android.content.Context
import android.net.Uri
import android.os.Build
import android.provider.MediaStore
import java.util.Calendar
import java.util.Locale

data class PhotoMediaItem(
    val mediaId: String,
    val uri: Uri,
    val relPath: String,
    val displayName: String,
    val size: Long,
    val modTimeSec: Long,
)

data class PhotoScanResult(
    val scanned: Int,
    val skippedLocal: Int,
    val candidates: List<PhotoMediaItem>,
    val maxWatermarkSec: Long,
    val scanMs: Long,
)

/**
 * Fast MediaStore scanner using SQL DATE_MODIFIED watermark queries (Immich-style)
 * so incremental gallery scans complete in tens of milliseconds without opening file bytes.
 */
object PhotoScanner {

    private const val WATERMARK_OVERLAP_SEC = 60L
    // Use API-1 constants from MediaStore.Images.Media (identical column names on Files/Video tables)
    // so minSdk 26 builds have zero NewApi lint issues.
    private const val COL_BUCKET_ID = MediaStore.Images.Media.BUCKET_ID
    private const val COL_BUCKET_NAME = MediaStore.Images.Media.BUCKET_DISPLAY_NAME
    private const val COL_DATE_TAKEN = MediaStore.Images.Media.DATE_TAKEN

    private fun filesUri(): Uri =
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            MediaStore.Files.getContentUri(MediaStore.VOLUME_EXTERNAL)
        } else {
            MediaStore.Files.getContentUri("external")
        }

    fun listAlbums(context: Context, includeVideos: Boolean): List<PhotoAlbumBucket> {
        val resolver = context.contentResolver
        val projection = arrayOf(
            COL_BUCKET_ID,
            COL_BUCKET_NAME,
            MediaStore.Files.FileColumns.SIZE,
        )
        val selection = buildMediaTypeClause(includeVideos) + " AND ${MediaStore.Files.FileColumns.SIZE} > 0"
        val counts = LinkedHashMap<String, Pair<String, Int>>()

        resolver.query(filesUri(), projection, selection, null, null)?.use { cursor ->
            val idIdx = cursor.getColumnIndex(COL_BUCKET_ID)
            val nameIdx = cursor.getColumnIndex(COL_BUCKET_NAME)
            while (cursor.moveToNext()) {
                val bid = if (idIdx >= 0) cursor.getString(idIdx) else null
                if (bid.isNullOrBlank()) continue
                val bname = (if (nameIdx >= 0) cursor.getString(nameIdx) else null).orEmpty().ifBlank { "相册" }
                val prev = counts[bid]
                counts[bid] = bname to ((prev?.second ?: 0) + 1)
            }
        }

        return counts.entries
            .map { (id, pair) -> PhotoAlbumBucket(bucketId = id, name = pair.first, count = pair.second) }
            .sortedWith(compareByDescending<PhotoAlbumBucket> { it.name.equals("Camera", ignoreCase = true) }.thenByDescending { it.count })
    }

    fun scanIncremental(
        context: Context,
        selectedBuckets: Set<String>,
        includeVideos: Boolean,
        watermarkSec: Long,
        backedUpIds: Map<String, Long>,
        fullCheck: Boolean,
    ): PhotoScanResult {
        val startMs = System.currentTimeMillis()
        val resolver = context.contentResolver
        val projection = arrayOf(
            MediaStore.Files.FileColumns._ID,
            MediaStore.Files.FileColumns.MEDIA_TYPE,
            MediaStore.Files.FileColumns.DISPLAY_NAME,
            COL_BUCKET_ID,
            COL_BUCKET_NAME,
            MediaStore.Files.FileColumns.SIZE,
            MediaStore.Files.FileColumns.DATE_MODIFIED,
            MediaStore.Files.FileColumns.DATE_ADDED,
            COL_DATE_TAKEN,
        )

        val clauses = mutableListOf(
            buildMediaTypeClause(includeVideos),
            "${MediaStore.Files.FileColumns.SIZE} > 0",
        )
        val args = mutableListOf<String>()

        if (selectedBuckets.isNotEmpty()) {
            val placeholders = selectedBuckets.joinToString(",") { "?" }
            clauses += "$COL_BUCKET_ID IN ($placeholders)"
            args += selectedBuckets
        }
        if (!fullCheck && watermarkSec > 0L) {
            val minSec = (watermarkSec - WATERMARK_OVERLAP_SEC).coerceAtLeast(0L)
            clauses += "(${MediaStore.Files.FileColumns.DATE_MODIFIED} >= ? OR ${MediaStore.Files.FileColumns.DATE_ADDED} >= ?)"
            args += minSec.toString()
            args += minSec.toString()
        }

        val selection = clauses.joinToString(" AND ")
        val sortOrder = "${MediaStore.Files.FileColumns.DATE_MODIFIED} ASC"

        var scanned = 0
        var skippedLocal = 0
        var maxWatermark = watermarkSec
        val candidates = mutableListOf<PhotoMediaItem>()
        val cal = Calendar.getInstance()

        resolver.query(filesUri(), projection, selection, args.toTypedArray(), sortOrder)?.use { cursor ->
            val idIdx = cursor.getColumnIndex(MediaStore.Files.FileColumns._ID)
            val typeIdx = cursor.getColumnIndex(MediaStore.Files.FileColumns.MEDIA_TYPE)
            val nameIdx = cursor.getColumnIndex(MediaStore.Files.FileColumns.DISPLAY_NAME)
            val bucketNameIdx = cursor.getColumnIndex(COL_BUCKET_NAME)
            val sizeIdx = cursor.getColumnIndex(MediaStore.Files.FileColumns.SIZE)
            val modIdx = cursor.getColumnIndex(MediaStore.Files.FileColumns.DATE_MODIFIED)
            val addedIdx = cursor.getColumnIndex(MediaStore.Files.FileColumns.DATE_ADDED)
            val takenIdx = cursor.getColumnIndex(COL_DATE_TAKEN)

            while (cursor.moveToNext()) {
                val id = if (idIdx >= 0) cursor.getLong(idIdx) else continue
                val size = if (sizeIdx >= 0) cursor.getLong(sizeIdx) else 0L
                if (size <= 0L) continue
                val mediaType = if (typeIdx >= 0) cursor.getInt(typeIdx) else MediaStore.Files.FileColumns.MEDIA_TYPE_IMAGE
                val name = (if (nameIdx >= 0) cursor.getString(nameIdx) else null).orEmpty().ifBlank { "media_$id" }
                val bucketName = sanitizeSegment((if (bucketNameIdx >= 0) cursor.getString(bucketNameIdx) else null).orEmpty().ifBlank { "Photos" })
                val modSec = if (modIdx >= 0) cursor.getLong(modIdx) else 0L
                val addedSec = if (addedIdx >= 0) cursor.getLong(addedIdx) else 0L
                val takenMs = if (takenIdx >= 0) cursor.getLong(takenIdx) else 0L
                val effectiveSec = maxOf(modSec, addedSec)
                if (effectiveSec > maxWatermark) {
                    maxWatermark = effectiveSec
                }

                scanned++
                val idStr = id.toString()
                if (!fullCheck && backedUpIds[idStr] == size) {
                    skippedLocal++
                    continue
                }

                val tsMs = when {
                    takenMs > 0L -> takenMs
                    effectiveSec > 0L -> effectiveSec * 1000L
                    else -> System.currentTimeMillis()
                }
                cal.timeInMillis = tsMs
                val year = cal.get(Calendar.YEAR)
                val month = String.format(Locale.US, "%02d", cal.get(Calendar.MONTH) + 1)
                val safeName = sanitizeSegment(name)
                val relPath = "$bucketName/$year/$month/$safeName"

                val contentUri = when (mediaType) {
                    MediaStore.Files.FileColumns.MEDIA_TYPE_VIDEO ->
                        ContentUris.withAppendedId(MediaStore.Video.Media.EXTERNAL_CONTENT_URI, id)
                    else ->
                        ContentUris.withAppendedId(MediaStore.Images.Media.EXTERNAL_CONTENT_URI, id)
                }

                candidates += PhotoMediaItem(
                    mediaId = idStr,
                    uri = contentUri,
                    relPath = relPath,
                    displayName = safeName,
                    size = size,
                    modTimeSec = effectiveSec,
                )
            }
        }

        return PhotoScanResult(
            scanned = scanned,
            skippedLocal = skippedLocal,
            candidates = candidates,
            maxWatermarkSec = maxWatermark,
            scanMs = System.currentTimeMillis() - startMs,
        )
    }

    private fun buildMediaTypeClause(includeVideos: Boolean): String =
        if (includeVideos) {
            "(${MediaStore.Files.FileColumns.MEDIA_TYPE}=${MediaStore.Files.FileColumns.MEDIA_TYPE_IMAGE} OR ${MediaStore.Files.FileColumns.MEDIA_TYPE}=${MediaStore.Files.FileColumns.MEDIA_TYPE_VIDEO})"
        } else {
            "${MediaStore.Files.FileColumns.MEDIA_TYPE}=${MediaStore.Files.FileColumns.MEDIA_TYPE_IMAGE}"
        }

    private fun sanitizeSegment(raw: String): String =
        raw.trim().replace('/', '_').replace('\\', '_').replace("\u0000", "").trimStart('.').ifBlank { "item" }
}
