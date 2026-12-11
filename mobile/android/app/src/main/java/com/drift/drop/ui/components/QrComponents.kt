package com.drift.drop.ui.components

import android.Manifest
import android.annotation.SuppressLint
import android.content.pm.PackageManager
import android.graphics.Bitmap
import android.graphics.Color as AndroidColor
import android.util.Size
import android.view.MotionEvent
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.camera.core.Camera
import androidx.camera.core.CameraSelector
import androidx.camera.core.FocusMeteringAction
import androidx.camera.core.ImageAnalysis
import androidx.camera.core.ImageProxy
import androidx.camera.core.Preview
import androidx.camera.core.resolutionselector.ResolutionSelector
import androidx.camera.core.resolutionselector.ResolutionStrategy
import androidx.camera.lifecycle.ProcessCameraProvider
import androidx.camera.view.PreviewView
import androidx.compose.foundation.Image
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.aspectRatio
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.Close
import androidx.compose.material.icons.outlined.ContentCopy
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.FilterChip
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableFloatStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.FilterQuality
import androidx.compose.ui.graphics.asImageBitmap
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.compose.ui.viewinterop.AndroidView
import androidx.compose.ui.window.Dialog
import androidx.compose.ui.window.DialogProperties
import androidx.core.content.ContextCompat
import androidx.lifecycle.compose.LocalLifecycleOwner
import com.google.zxing.BarcodeFormat
import com.google.zxing.BinaryBitmap
import com.google.zxing.DecodeHintType
import com.google.zxing.EncodeHintType
import com.google.zxing.PlanarYUVLuminanceSource
import com.google.zxing.common.GlobalHistogramBinarizer
import com.google.zxing.common.HybridBinarizer
import com.google.zxing.qrcode.QRCodeReader
import com.google.zxing.qrcode.QRCodeWriter
import com.google.zxing.qrcode.decoder.ErrorCorrectionLevel
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.math.min

fun generateQrBitmap(content: String, sizePx: Int = 0): Bitmap? {
    if (content.isBlank()) return null
    return runCatching {
        val hints = mapOf(
            EncodeHintType.CHARACTER_SET to "UTF-8",
            EncodeHintType.ERROR_CORRECTION to ErrorCorrectionLevel.L,
            EncodeHintType.MARGIN to 2,
        )
        // sizePx == 0 yields a crisp 1px-per-module bitmap drawn with FilterQuality.None.
        val matrix = QRCodeWriter().encode(content, BarcodeFormat.QR_CODE, sizePx, sizePx, hints)
        val w = matrix.width
        val h = matrix.height
        val pixels = IntArray(w * h)
        for (y in 0 until h) {
            val rowOffset = y * w
            for (x in 0 until w) {
                pixels[rowOffset + x] = if (matrix[x, y]) AndroidColor.BLACK else AndroidColor.WHITE
            }
        }
        Bitmap.createBitmap(w, h, Bitmap.Config.ARGB_8888).apply {
            setPixels(pixels, 0, w, 0, 0, w, h)
        }
    }.getOrNull()
}

@Composable
fun QrCodeDialog(
    title: String,
    subtitle: String,
    payload: String,
    lanPayload: String = "",
    onDismiss: () -> Unit,
    onCopy: (String) -> Unit,
) {
    val hasLanMode = lanPayload.isNotBlank() && lanPayload != payload
    var useLanMode by remember(payload, lanPayload) { mutableStateOf(hasLanMode) }
    val activePayload = if (hasLanMode && useLanMode) lanPayload else payload
    val activeSubtitle = when {
        hasLanMode && useLanMode -> "局域网极简码（极易秒扫）：扫码后自动通过局域网同步跨网地址与自建 DERP 列表"
        hasLanMode -> "跨网完整码（含 P2P 地址，适用于不同局域网远程发图扫码，5 分钟内有效）"
        else -> subtitle
    }
    val bmp = remember(activePayload) { generateQrBitmap(activePayload) }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = { Text(title, fontWeight = FontWeight.Bold) },
        text = {
            Column(
                horizontalAlignment = Alignment.CenterHorizontally,
                verticalArrangement = Arrangement.spacedBy(10.dp),
                modifier = Modifier.fillMaxWidth(),
            ) {
                if (hasLanMode) {
                    Row(
                        horizontalArrangement = Arrangement.spacedBy(8.dp),
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        FilterChip(
                            selected = useLanMode,
                            onClick = { useLanMode = true },
                            label = { Text("局域网极简码") },
                        )
                        FilterChip(
                            selected = !useLanMode,
                            onClick = { useLanMode = false },
                            label = { Text("跨网完整码") },
                        )
                    }
                }
                if (activeSubtitle.isNotBlank()) {
                    Text(
                        text = activeSubtitle,
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                        textAlign = TextAlign.Center,
                    )
                }
                if (bmp != null) {
                    Surface(
                        color = Color.White,
                        shape = RoundedCornerShape(14.dp),
                        shadowElevation = 2.dp,
                    ) {
                        Image(
                            bitmap = bmp.asImageBitmap(),
                            contentDescription = "配对二维码",
                            filterQuality = FilterQuality.None,
                            modifier = Modifier
                                .padding(12.dp)
                                .size(240.dp),
                        )
                    }
                }
                Text(
                    text = truncateMiddle(activePayload, 56),
                    style = MaterialTheme.typography.labelSmall,
                    fontFamily = FontFamily.Monospace,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    textAlign = TextAlign.Center,
                )
            }
        },
        confirmButton = {
            Button(onClick = { onCopy(activePayload) }) {
                Icon(Icons.Outlined.ContentCopy, contentDescription = null, modifier = Modifier.size(16.dp))
                Spacer(Modifier.size(6.dp))
                Text("复制地址")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("关闭")
            }
        },
    )
}

@Composable
fun QrScannerDialog(
    onScanned: (String) -> Unit,
    onDismiss: () -> Unit,
) {
    val context = LocalContext.current
    var hasPermission by remember {
        mutableStateOf(
            ContextCompat.checkSelfPermission(context, Manifest.permission.CAMERA) ==
                PackageManager.PERMISSION_GRANTED,
        )
    }
    val permLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.RequestPermission(),
    ) { granted ->
        hasPermission = granted
    }

    LaunchedEffect(Unit) {
        if (!hasPermission) {
            permLauncher.launch(Manifest.permission.CAMERA)
        }
    }

    Dialog(
        onDismissRequest = onDismiss,
        properties = DialogProperties(usePlatformDefaultWidth = false),
    ) {
        Surface(
            modifier = Modifier.fillMaxSize(),
            color = Color.Black,
        ) {
            if (!hasPermission) {
                Column(
                    modifier = Modifier
                        .fillMaxSize()
                        .padding(24.dp),
                    horizontalAlignment = Alignment.CenterHorizontally,
                    verticalArrangement = Arrangement.Center,
                ) {
                    Text(
                        text = "需要相机权限才能扫描设备二维码",
                        color = Color.White,
                        style = MaterialTheme.typography.titleMedium,
                        textAlign = TextAlign.Center,
                    )
                    Spacer(Modifier.height(16.dp))
                    Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                        TextButton(onClick = onDismiss) {
                            Text("取消", color = Color.White)
                        }
                        Button(onClick = { permLauncher.launch(Manifest.permission.CAMERA) }) {
                            Text("授予相机权限")
                        }
                    }
                }
            } else {
                CameraQrPreview(
                    onScanned = onScanned,
                    onDismiss = onDismiss,
                )
            }
        }
    }
}

@SuppressLint("ClickableViewAccessibility")
@Composable
private fun CameraQrPreview(
    onScanned: (String) -> Unit,
    onDismiss: () -> Unit,
) {
    val lifecycleOwner = LocalLifecycleOwner.current
    val cameraExecutor = remember { Executors.newSingleThreadExecutor() }
    val handled = remember { AtomicBoolean(false) }
    val boundProvider = remember { mutableStateOf<ProcessCameraProvider?>(null) }
    val boundCamera = remember { mutableStateOf<Camera?>(null) }
    var zoomRatio by remember { mutableFloatStateOf(1f) }

    fun applyZoom(target: Float) {
        val cam = boundCamera.value ?: return
        val zs = cam.cameraInfo.zoomState.value
        val clamped = if (zs != null) {
            target.coerceIn(zs.minZoomRatio, zs.maxZoomRatio)
        } else {
            target
        }
        zoomRatio = clamped
        runCatching { cam.cameraControl.setZoomRatio(clamped) }
    }

    DisposableEffect(Unit) {
        onDispose {
            boundCamera.value = null
            runCatching { boundProvider.value?.unbindAll() }
            boundProvider.value = null
            cameraExecutor.shutdown()
        }
    }

    Box(modifier = Modifier.fillMaxSize()) {
        AndroidView(
            modifier = Modifier.fillMaxSize(),
            factory = { ctx ->
                val previewView = PreviewView(ctx)
                val cameraProviderFuture = ProcessCameraProvider.getInstance(ctx)
                cameraProviderFuture.addListener(
                    {
                        if (cameraExecutor.isShutdown) return@addListener
                        val cameraProvider = runCatching { cameraProviderFuture.get() }.getOrNull() ?: return@addListener
                        boundProvider.value = cameraProvider
                        val preview = Preview.Builder().build().also {
                            it.surfaceProvider = previewView.surfaceProvider
                        }
                        // High-density pairing QR codes (Version 9-12) need >= 720p portrait width
                        // so each module gets 6-10+ camera pixels even when scanning computer screens.
                        val resSelector = ResolutionSelector.Builder()
                            .setResolutionStrategy(
                                ResolutionStrategy(
                                    Size(1280, 720),
                                    ResolutionStrategy.FALLBACK_RULE_CLOSEST_HIGHER_THEN_LOWER,
                                ),
                            )
                            .build()
                        val analysis = ImageAnalysis.Builder()
                            .setResolutionSelector(resSelector)
                            .setBackpressureStrategy(ImageAnalysis.STRATEGY_KEEP_ONLY_LATEST)
                            .build()
                        val analyzer = ZxingQrAnalyzer { raw ->
                            if (handled.compareAndSet(false, true)) {
                                previewView.post { onScanned(raw) }
                            }
                        }
                        analysis.setAnalyzer(cameraExecutor, analyzer)
                        val camera = runCatching {
                            cameraProvider.unbindAll()
                            cameraProvider.bindToLifecycle(
                                lifecycleOwner,
                                CameraSelector.DEFAULT_BACK_CAMERA,
                                preview,
                                analysis,
                            )
                        }.getOrNull()
                        boundCamera.value = camera

                        if (camera != null) {
                            // Trigger an initial center focus lock once the preview surface is laid out.
                            previewView.post {
                                if (previewView.width > 0 && previewView.height > 0) {
                                    val pt = previewView.meteringPointFactory.createPoint(
                                        previewView.width / 2f,
                                        previewView.height / 2f,
                                    )
                                    val action = FocusMeteringAction.Builder(pt)
                                        .setAutoCancelDuration(3, TimeUnit.SECONDS)
                                        .build()
                                    runCatching { camera.cameraControl.startFocusAndMetering(action) }
                                }
                            }
                            // Allow tap-to-focus anywhere on the camera preview.
                            previewView.setOnTouchListener { _, event ->
                                if (event.action == MotionEvent.ACTION_UP) {
                                    val pt = previewView.meteringPointFactory.createPoint(event.x, event.y)
                                    val action = FocusMeteringAction.Builder(pt)
                                        .setAutoCancelDuration(3, TimeUnit.SECONDS)
                                        .build()
                                    runCatching { camera.cameraControl.startFocusAndMetering(action) }
                                }
                                true
                            }
                        }
                    },
                    ContextCompat.getMainExecutor(ctx),
                )
                previewView
            },
        )

        // Top bar
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(top = 42.dp, start = 16.dp, end = 16.dp),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween,
        ) {
            Text(
                text = "扫描 Drift 设备二维码",
                color = Color.White,
                style = MaterialTheme.typography.titleMedium,
                fontWeight = FontWeight.SemiBold,
            )
            IconButton(
                onClick = onDismiss,
                modifier = Modifier
                    .clip(RoundedCornerShape(999.dp))
                    .background(Color(0x66000000)),
            ) {
                Icon(Icons.Outlined.Close, contentDescription = "关闭扫码", tint = Color.White)
            }
        }

        // Center viewfinder frame
        Box(
            modifier = Modifier
                .align(Alignment.Center)
                .fillMaxWidth(0.68f)
                .aspectRatio(1f)
                .border(2.5.dp, Color(0xFF60A5FA), RoundedCornerShape(18.dp)),
        )

        // Zoom controls + tip
        Column(
            modifier = Modifier
                .align(Alignment.BottomCenter)
                .padding(horizontal = 28.dp, vertical = 44.dp),
            horizontalAlignment = Alignment.CenterHorizontally,
            verticalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            Row(
                horizontalArrangement = Arrangement.spacedBy(8.dp),
                modifier = Modifier
                    .clip(RoundedCornerShape(999.dp))
                    .background(Color(0x88000000))
                    .padding(horizontal = 8.dp, vertical = 6.dp),
            ) {
                listOf(1f to "1×", 1.5f to "1.5×", 2f to "2×").forEach { (ratio, label) ->
                    val active = kotlin.math.abs(zoomRatio - ratio) < 0.15f
                    Text(
                        text = label,
                        color = if (active) Color.Black else Color.White,
                        style = MaterialTheme.typography.labelMedium,
                        fontWeight = FontWeight.SemiBold,
                        modifier = Modifier
                            .clip(RoundedCornerShape(999.dp))
                            .background(if (active) Color(0xFF93C5FD) else Color.Transparent)
                            .clickable { applyZoom(ratio) }
                            .padding(horizontal = 12.dp, vertical = 5.dp),
                    )
                }
            }
            Text(
                text = "请将二维码置于框内 · 轻点画面可重新对焦，偏远或近距虚焦时可切换 1.5×/2×",
                color = Color(0xDDFFFFFF),
                style = MaterialTheme.typography.bodySmall,
                textAlign = TextAlign.Center,
                modifier = Modifier
                    .clip(RoundedCornerShape(12.dp))
                    .background(Color(0x88000000))
                    .padding(horizontal = 14.dp, vertical = 10.dp),
            )
        }
    }
}

private class ZxingQrAnalyzer(
    private val onResult: (String) -> Unit,
) : ImageAnalysis.Analyzer {

    private val reader = QRCodeReader()
    private val hints = mapOf(
        DecodeHintType.TRY_HARDER to true,
        DecodeHintType.ALSO_INVERTED to true,
        DecodeHintType.CHARACTER_SET to "UTF-8",
    )

    private var rawBuf = ByteArray(0)
    private var tightBuf = ByteArray(0)
    private var frameCounter = 0

    override fun analyze(image: ImageProxy) {
        try {
            val plane = image.planes.firstOrNull() ?: return
            val buffer = plane.buffer
            buffer.rewind()
            val remaining = buffer.remaining()
            if (rawBuf.size < remaining) {
                rawBuf = ByteArray(remaining)
            }
            buffer.get(rawBuf, 0, remaining)

            val width = image.width
            val height = image.height
            val rowStride = plane.rowStride
            val pixelStride = plane.pixelStride
            val data = if (rowStride == width && pixelStride == 1) {
                rawBuf
            } else {
                val needed = width * height
                if (tightBuf.size < needed) {
                    tightBuf = ByteArray(needed)
                }
                if (pixelStride == 1) {
                    for (y in 0 until height) {
                        val srcPos = y * rowStride
                        if (srcPos + width <= remaining) {
                            System.arraycopy(rawBuf, srcPos, tightBuf, y * width, width)
                        }
                    }
                } else {
                    for (y in 0 until height) {
                        val rowStart = y * rowStride
                        val dstRow = y * width
                        for (x in 0 until width) {
                            val idx = rowStart + x * pixelStride
                            if (idx < remaining) {
                                tightBuf[dstRow + x] = rawBuf[idx]
                            }
                        }
                    }
                }
                tightBuf
            }

            // Pass 1 & 2: center square crop matching the viewfinder (excludes surrounding screen UI clutter).
            val cropSide = (min(width, height) * 0.78f).toInt().coerceAtLeast(1)
            val cropLeft = (width - cropSide) / 2
            val cropTop = (height - cropSide) / 2
            val centerSource = PlanarYUVLuminanceSource(
                data,
                width,
                height,
                cropLeft,
                cropTop,
                cropSide,
                cropSide,
                false,
            )
            val centerText = tryDecode(centerSource, useHybrid = true)
                ?: tryDecode(centerSource, useHybrid = false)
            if (!centerText.isNullOrBlank()) {
                onResult(centerText)
                return
            }

            // Pass 3: full-frame fallback (alternating Hybrid / GlobalHistogram across frames).
            val fullSource = PlanarYUVLuminanceSource(
                data,
                width,
                height,
                0,
                0,
                width,
                height,
                false,
            )
            val useHybridFull = (frameCounter++ and 1) == 0
            val fullText = tryDecode(fullSource, useHybrid = useHybridFull)
            if (!fullText.isNullOrBlank()) {
                onResult(fullText)
            }
        } catch (_: Exception) {
            // Expected when no QR code is present in the frame.
        } finally {
            reader.reset()
            image.close()
        }
    }

    private fun tryDecode(source: PlanarYUVLuminanceSource, useHybrid: Boolean): String? {
        return try {
            val binarizer = if (useHybrid) HybridBinarizer(source) else GlobalHistogramBinarizer(source)
            reader.decode(BinaryBitmap(binarizer), hints).text
        } catch (_: Exception) {
            null
        } finally {
            reader.reset()
        }
    }
}
