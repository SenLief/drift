package com.drift.drop.ui.theme

import android.app.Activity
import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.darkColorScheme
import androidx.compose.material3.lightColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.runtime.CompositionLocalProvider
import androidx.compose.runtime.Immutable
import androidx.compose.runtime.SideEffect
import androidx.compose.runtime.staticCompositionLocalOf
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalView
import androidx.core.view.WindowCompat
import com.drift.drop.data.ThemeMode

@Immutable
data class DriftColors(
    val subtleSurface: Color,
    val pillGreenBg: Color,
    val pillGreenFg: Color,
    val pillBlueBg: Color,
    val pillBlueFg: Color,
    val pillRedBg: Color,
    val pillRedFg: Color,
    val pillGrayBg: Color,
    val pillGrayFg: Color,
    val onlineDot: Color,
    val offlineDot: Color,
    val switchCheckedTrack: Color,
    val switchCheckedThumb: Color,
    val switchUncheckedTrack: Color,
    val switchUncheckedThumb: Color,
    val switchUncheckedBorder: Color,
)

private val LightDriftColors = DriftColors(
    subtleSurface = Color(0xFFF2F4F8),
    pillGreenBg = Color(0x2410B981),
    pillGreenFg = Color(0xFF047857),
    pillBlueBg = Color(0x243B82F6),
    pillBlueFg = Color(0xFF1D4ED8),
    pillRedBg = Color(0x24EF4444),
    pillRedFg = Color(0xFFB91C1C),
    pillGrayBg = Color(0x2464748B),
    pillGrayFg = Color(0xFF475569),
    onlineDot = Color(0xFF10B981),
    offlineDot = Color(0xFF94A3B8),
    switchCheckedTrack = Color(0xFF2563EB),
    switchCheckedThumb = Color(0xFFFFFFFF),
    switchUncheckedTrack = Color(0xFFE2E8F0),
    switchUncheckedThumb = Color(0xFF475569),
    switchUncheckedBorder = Color(0xFF64748B),
)

private val DarkDriftColors = DriftColors(
    subtleSurface = Color(0xFF272B33),
    pillGreenBg = Color(0x3810B981),
    pillGreenFg = Color(0xFF34D399),
    pillBlueBg = Color(0x3D3B82F6),
    pillBlueFg = Color(0xFF60A5FA),
    pillRedBg = Color(0x3DEF4444),
    pillRedFg = Color(0xFFF87171),
    pillGrayBg = Color(0x2E94A3B8),
    pillGrayFg = Color(0xFF94A3B8),
    onlineDot = Color(0xFF34D399),
    offlineDot = Color(0xFF64748B),
    switchCheckedTrack = Color(0xFF3B82F6),
    switchCheckedThumb = Color(0xFFFFFFFF),
    switchUncheckedTrack = Color(0xFF2D323E),
    switchUncheckedThumb = Color(0xFFCBD5E1),
    switchUncheckedBorder = Color(0xFF64748B),
)

val LocalDriftColors = staticCompositionLocalOf { LightDriftColors }

private val LightColorScheme = lightColorScheme(
    primary = Color(0xFF2563EB),
    onPrimary = Color.White,
    primaryContainer = Color(0xFFDBEAFE),
    onPrimaryContainer = Color(0xFF1E3A8A),
    secondary = Color(0xFF0EA5E9),
    onSecondary = Color.White,
    secondaryContainer = Color(0xFFDBEAFE),
    onSecondaryContainer = Color(0xFF1D4ED8),
    background = Color(0xFFF5F6F8),
    onBackground = Color(0xFF111827),
    surface = Color(0xFFFFFFFF),
    onSurface = Color(0xFF111827),
    surfaceVariant = Color(0xFFECEEF2),
    onSurfaceVariant = Color(0xFF64748B),
    surfaceContainerLowest = Color(0xFFFFFFFF),
    surfaceContainerLow = Color(0xFFF8FAFC),
    surfaceContainer = Color(0xFFF1F5F9),
    surfaceContainerHigh = Color(0xFFFFFFFF),
    surfaceContainerHighest = Color(0xFFE2E8F0),
    outline = Color(0xFF94A3B8),
    outlineVariant = Color(0xFFE2E8F0),
    error = Color(0xFFDC2626),
)

private val DarkColorScheme = darkColorScheme(
    primary = Color(0xFF60A5FA),
    onPrimary = Color(0xFF0B1120),
    primaryContainer = Color(0xFF1E3A8A),
    onPrimaryContainer = Color(0xFFDBEAFE),
    secondary = Color(0xFF38BDF8),
    onSecondary = Color(0xFF0B1120),
    secondaryContainer = Color(0xFF1E3A5F),
    onSecondaryContainer = Color(0xFFBFDBFE),
    background = Color(0xFF141518),
    onBackground = Color(0xFFF1F5F9),
    surface = Color(0xFF20232A),
    onSurface = Color(0xFFF1F5F9),
    surfaceVariant = Color(0xFF272B33),
    onSurfaceVariant = Color(0xFF94A3B8),
    surfaceContainerLowest = Color(0xFF141518),
    surfaceContainerLow = Color(0xFF1B1D22),
    surfaceContainer = Color(0xFF1E2128),
    surfaceContainerHigh = Color(0xFF242832),
    surfaceContainerHighest = Color(0xFF2D323E),
    outline = Color(0xFF64748B),
    outlineVariant = Color(0xFF333945),
    error = Color(0xFFF87171),
)

@Composable
fun DriftTheme(
    themeMode: ThemeMode,
    content: @Composable () -> Unit,
) {
    val dark = when (themeMode) {
        ThemeMode.SYSTEM -> isSystemInDarkTheme()
        ThemeMode.LIGHT -> false
        ThemeMode.DARK -> true
    }
    val colors = if (dark) DarkColorScheme else LightColorScheme
    val extra = if (dark) DarkDriftColors else LightDriftColors

    val view = LocalView.current
    if (!view.isInEditMode) {
        SideEffect {
            val window = (view.context as? Activity)?.window ?: return@SideEffect
            runCatching {
                val controller = WindowCompat.getInsetsController(window, view)
                controller.isAppearanceLightStatusBars = !dark
                controller.isAppearanceLightNavigationBars = !dark
            }
        }
    }

    CompositionLocalProvider(LocalDriftColors provides extra) {
        MaterialTheme(
            colorScheme = colors,
            content = content,
        )
    }
}
