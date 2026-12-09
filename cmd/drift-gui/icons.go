package main

import (
	"bytes"
	_ "embed"
	"image"
	"image/color"
	"image/png"
	"runtime"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
)

//go:embed appicon.png
var appIconPNG []byte

//go:embed brandicon.png
var brandIconPNG []byte

func strokeIcon(shapes string) *ui.SVG {
	return ui.MustParseSVG([]byte(
		`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round">` +
			shapes + `</svg>`,
	))
}

func loadBrandLogo() *ui.Bitmap {
	bmp, err := ui.DecodeBitmap(brandIconPNG)
	if err != nil {
		panic("decode embedded brandicon.png: " + err.Error())
	}
	return bmp
}

var (
	brandLogo = loadBrandLogo()

	// Line-art emblem matching the AppIcon's interlocking A-triangle & infinity-transfer arrows.
	trayEmblem = ui.MustParseSVG([]byte(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.85" stroke-linecap="round" stroke-linejoin="round">
	<path d="M13.8 14.9 L9.3 17.9 C6.3 19.9 3.1 17.6 4.5 14.3 L9.6 5.2 C10.7 3.3 13.3 3.3 14.4 5.2 L17.4 11.4"/>
	<path d="M14.7 10.6 L17.6 11.8 L18.5 8.9"/>
	<path d="M13.8 14.9 C16.0 13.5 19.0 13.6 19.9 15.7 C20.8 17.8 19.2 20.1 16.9 19.8 C15.2 19.6 13.9 18.2 12.8 16.7"/>
	<path d="M11.3 14.3 L9.7 11.6"/>
	<path d="M9.3 14.3 L9.6 11.4 L12.4 12.0"/>
</svg>`))

	iconOverview = strokeIcon(`<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>`)
	iconProjects = strokeIcon(`<path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/>`)
	iconDrop     = strokeIcon(`<path d="M22 2 11 13"/><path d="M22 2 15 22l-4-9-9-4z"/>`)
	iconLogs     = strokeIcon(`<path d="M4 6h16M4 12h16M4 18h10"/>`)
	iconSettings = strokeIcon(`<circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-4 0v-.09a1.65 1.65 0 0 0-1-1.51 1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1 0-4h.09a1.65 1.65 0 0 0 1.51-1 1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9c.26.6.85 1 1.51 1H21a2 2 0 0 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/>`)
	iconUpload   = strokeIcon(`<path d="M12 16V4m0 0-4 4m4-4 4 4"/><path d="M4 17v2a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-2"/>`)
	iconSync     = strokeIcon(`<path d="M21 12a9 9 0 0 0-15.5-6.3L3 8"/><path d="M3 3v5h5"/><path d="M3 12a9 9 0 0 0 15.5 6.3L21 16"/><path d="M21 21v-5h-5"/>`)
	iconFolder   = strokeIcon(`<path d="M4 20h16a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9l-2-2H4a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2z"/>`)
)

// trayIcon renders a crisp 36x36 (@2x 18pt) transparent-background line-art icon
// matching the AppIcon emblem without any outer frame or opaque background box.
func trayIcon() []byte {
	src := ui.Render(func() {
		ui.Box().Style(
			s.Width(18),
			s.Height(18),
			s.Background(s.Hex("#ffffff")),
			s.Align(s.Center),
			s.Justify(s.Center),
		).Children(func() {
			ui.Icon(trayEmblem).Style(s.FontSize(17), s.TextColor(s.Hex("#000000")))
		})
	}, 18, 18, 2)

	// Convert white-background luminance mask into pure RGBA alpha so macOS template
	// icons (and Windows/Linux trays) render ONLY the crisp vector lines with zero box.
	bounds := src.Bounds()
	dst := image.NewNRGBA(image.Rect(0, 0, bounds.Dx(), bounds.Dy()))
	var cr, cg, cb uint8 = 0x3b, 0x82, 0xf6
	if runtime.GOOS == "darwin" {
		cr, cg, cb = 0, 0, 0
	}
	for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
		for x := bounds.Min.X; x < bounds.Max.X; x++ {
			r, g, b, _ := src.At(x, y).RGBA()
			lum := (r*299 + g*587 + b*114) / 1000 // 0..65535
			a := uint8(255 - (lum >> 8))
			if a < 8 {
				continue
			}
			dst.SetNRGBA(x-bounds.Min.X, y-bounds.Min.Y, color.NRGBA{R: cr, G: cg, B: cb, A: a})
		}
	}

	var b bytes.Buffer
	_ = png.Encode(&b, dst)
	return b.Bytes()
}
