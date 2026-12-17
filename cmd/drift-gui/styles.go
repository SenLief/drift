package main

import (
	s "github.com/egoist/mygo/style"
)

var (
	// Semantic adaptive colors
	canvasBg      = s.LightDark(s.Hex("#f5f6f8"), s.Hex("#141518"))
	sidebarBg     = s.LightDark(s.Hex("#eceef2"), s.Hex("#1b1d22"))
	cardBg        = s.LightDark(s.Hex("#ffffff"), s.Hex("#20232a"))
	subtleSurface = s.LightDark(s.Hex("#f2f4f8"), s.Hex("#272b33"))
	pillGreenBg   = s.LightDark(s.RGBA(16, 185, 129, 0.14), s.RGBA(16, 185, 129, 0.22))
	pillGreenFg   = s.LightDark(s.Hex("#047857"), s.Hex("#34d399"))
	pillBlueBg    = s.LightDark(s.RGBA(59, 130, 246, 0.14), s.RGBA(59, 130, 246, 0.24))
	pillBlueFg    = s.LightDark(s.Hex("#1d4ed8"), s.Hex("#60a5fa"))
	pillRedBg     = s.LightDark(s.RGBA(239, 68, 68, 0.14), s.RGBA(239, 68, 68, 0.24))
	pillRedFg     = s.LightDark(s.Hex("#b91c1c"), s.Hex("#f87171"))
	pillGrayBg    = s.LightDark(s.RGBA(100, 116, 139, 0.14), s.RGBA(148, 163, 184, 0.18))
	pillGrayFg    = s.Palette.TextMuted
	pillAmberBg   = s.LightDark(s.RGBA(245, 158, 11, 0.16), s.RGBA(245, 158, 11, 0.24))
	pillAmberFg   = s.LightDark(s.Hex("#b45309"), s.Hex("#fbbf24"))

	// Layout shells
	windowShell = s.Of(s.Direction(s.Horizontal), s.Width(s.Fill), s.Height(s.Fill), s.Align(s.Stretch), s.Background(canvasBg))
	sidebarPane = s.Of(s.Width(224), s.NoShrink(true), s.Padding(16, 12), s.Gap(12), s.Background(sidebarBg),
		s.BorderWidth(0, 1, 0, 0), s.BorderColor(s.Palette.Border))
	sidebarList = s.Of(s.Grow(1), s.Background(s.Transparent))
	mainColumn  = s.Of(s.Grow(1), s.MinWidth(0), s.Height(s.Fill))
	pageScroll  = s.Of(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Padding(24, 28, 28), s.Gap(18))

	// Brand & sidebar footer
	brandRow    = s.Of(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(10), s.Padding(4, 8, 8))
	brandMark   = s.Of(s.Width(30), s.Height(30), s.NoShrink(true))
	brandTitle  = s.Of(s.FontSize(16), s.FontWeight(s.Bold))
	brandSub    = s.Of(s.FontSize(11), s.TextColor(s.Palette.TextMuted), s.MaxLines(1))
	sideFoot    = s.Of(s.Padding(10, 10), s.Gap(6), s.Radius(8), s.Background(cardBg), s.BorderWidth(1), s.BorderColor(s.Palette.Border))
	sideDotRow  = s.Of(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8))
	dotGreen    = s.Of(s.Width(8), s.Height(8), s.Radius(4), s.Background(s.Palette.Success), s.NoShrink(true))
	dotMuted    = s.Of(s.Width(8), s.Height(8), s.Radius(4), s.Background(s.Palette.TextMuted.Alpha(0.45)), s.NoShrink(true))
	sideFootTxt = s.Of(s.FontSize(11), s.TextColor(s.Palette.TextMuted), s.MaxLines(1))

	// Typography
	pageTitleStyle = s.Of(s.FontSize(22), s.FontWeight(s.Bold))
	pageSubStyle   = s.Of(s.FontSize(13), s.TextColor(s.Palette.TextMuted))
	sectionTitle   = s.Of(s.FontSize(14), s.FontWeight(s.Bold))
	cardTitleStyle = s.Of(s.FontSize(14), s.FontWeight(s.Bold))
	cardTitleMuted = s.Of(s.FontSize(14), s.FontWeight(s.Bold), s.TextColor(s.Palette.TextMuted))
	bodyText       = s.Of(s.FontSize(13))
	mutedText      = s.Of(s.FontSize(12), s.TextColor(s.Palette.TextMuted))
	monoSmall      = s.Of(s.Font("monospace"), s.FontSize(12), s.TextColor(s.Palette.TextMuted))
	statNumber     = s.Of(s.FontSize(26), s.FontWeight(s.Bold))
	statLabel      = s.Of(s.FontSize(12), s.TextColor(s.Palette.TextMuted))

	// Cards & grids
	cardStyle = s.Of(s.Width(s.Fill), s.Padding(16, 18), s.Gap(12), s.Radius(12),
		s.Background(cardBg), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
		s.Shadow(s.BoxShadow{Y: 1, Blur: 3, Color: s.RGBA(0, 0, 0, 0.05)}))
	statGrid4 = s.Of(s.Width(s.Fill), s.Columns(s.Repeat(4, s.Fr(1))), s.Gap(12))
	twoCol    = s.Of(s.Width(s.Fill), s.Columns(s.Repeat(2, s.Fr(1))), s.Gap(14), s.Align(s.Start))
	statCard  = s.Of(s.Padding(14, 16), s.Gap(4), s.Radius(12), s.Background(cardBg),
		s.BorderWidth(1), s.BorderColor(s.Palette.Border))

	// Common rows & controls
	headerRow    = s.Of(s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(12))
	hRow         = s.Of(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8))
	hRowNoShrink = s.Of(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(10), s.NoShrink(true))
	hRowWrap     = s.Of(s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8), s.Wrap(true))
	growCol      = s.Of(s.Grow(1), s.MinWidth(0), s.Gap(3))
	growFlex     = s.Of(s.Grow(1), s.MinWidth(0))
	searchInput  = s.Of(s.Width(220))
	formRow      = s.Of(s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(12))
	formLabel    = s.Of(s.Width(130), s.NoShrink(true), s.FontSize(13), s.TextColor(s.Palette.TextMuted))
	formField    = s.Of(s.Grow(1), s.MinWidth(0))
	modalPanel   = s.Of(s.Width(500), s.Gap(14))
	modalTitle   = s.Of(s.FontSize(17), s.FontWeight(s.Bold))
	modalActions = s.Of(s.Width(s.Fill), s.Direction(s.Horizontal), s.Justify(s.End), s.Gap(8))
	dangerBtn    = s.Of(s.TextColor(s.Palette.Danger))

	// Badges / Pills
	pillBase  = s.Of(s.Padding(2, 8), s.Radius(999), s.FontSize(11), s.FontWeight(s.Bold), s.NoShrink(true))
	pillGreen = s.Of(pillBase, s.Background(pillGreenBg), s.TextColor(pillGreenFg))
	pillBlue  = s.Of(pillBase, s.Background(pillBlueBg), s.TextColor(pillBlueFg))
	pillRed   = s.Of(pillBase, s.Background(pillRedBg), s.TextColor(pillRedFg))
	pillGray  = s.Of(pillBase, s.Background(pillGrayBg), s.TextColor(pillGrayFg))
	pillAmber = s.Of(pillBase, s.Background(pillAmberBg), s.TextColor(pillAmberFg))

	// Drop zone, text drop & peer cards
	textAreaStyle = s.Of(s.Width(s.Fill), s.MinHeight(92), s.MaxHeight(180))
	dropZoneIdle  = s.Of(s.Width(s.Fill), s.MinHeight(124), s.Padding(20), s.Gap(8), s.Radius(12),
		s.Background(subtleSurface), s.BorderWidth(1), s.BorderColor(s.Palette.BorderStrong),
		s.Justify(s.Center), s.Align(s.Center))
	dropZoneOver = s.Of(dropZoneIdle, s.BorderWidth(2), s.BorderColor(s.Palette.Accent), s.Background(pillBlueBg))
	peerItemBase = s.Of(s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(12),
		s.Padding(12, 14), s.Radius(10), s.Background(subtleSurface),
		s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Cursor(s.CursorPointer),
		s.Hover(s.BorderColor(s.Palette.Accent)))
	peerItemOffline = s.Of(s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(12),
		s.Padding(12, 14), s.Radius(10), s.Background(subtleSurface),
		s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Cursor(s.CursorDefault), s.Opacity(0.58))
	peerItemSelected = s.Of(peerItemBase, s.BorderWidth(2), s.BorderColor(s.Palette.Accent), s.Background(pillBlueBg))

	// Empty state & status bar
	progressBox = s.Of(s.Width(s.Fill), s.Padding(10, 12), s.Gap(6), s.Radius(8),
		s.Background(subtleSurface), s.BorderWidth(1), s.BorderColor(s.Palette.Border))
	emptyBox = s.Of(s.Width(s.Fill), s.Padding(28, 20), s.Gap(8), s.Radius(12),
		s.Background(subtleSurface), s.Align(s.Center), s.Justify(s.Center))
	logRowStyle = s.Of(s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(10),
		s.Padding(6, 10), s.Radius(6), s.Background(subtleSurface))
	footerBar = s.Of(s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(12),
		s.Padding(7, 20), s.Background(sidebarBg), s.BorderWidth(1, 0, 0, 0), s.BorderColor(s.Palette.Border))
	footerText = s.Of(s.FontSize(11), s.TextColor(s.Palette.TextMuted), s.MaxLines(1))
)
