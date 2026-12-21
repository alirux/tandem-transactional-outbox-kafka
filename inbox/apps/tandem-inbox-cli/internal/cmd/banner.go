package cmd

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/output"
)

// The logo's colors, from the 256-color palette rather than 24-bit: every terminal that
// passes the color gate renders these, while truecolor is still missing from some. The
// same palette as Tandem's own CLI, since the mark is Tandem's read from the consumer side.
const (
	logoBlue   output.Color = "\033[38;5;33m"
	logoGreen  output.Color = "\033[38;5;76m"
	logoTeal   output.Color = "\033[38;5;43m"
	logoOrange output.Color = "\033[38;5;214m"
	logoPink   output.Color = "\033[38;5;204m"
)

// logoMark is docs/tandem-inbox-logo.svg on an 8-pixel-high grid: the two chevrons arrive,
// the second rests on the high-water mark (the bar, 'W'), and past it the events sit in the
// two lanes. Each pixel is the letter of its color in logoColors, '.' an empty one; 'W' has
// no color of its own and keeps the terminal's foreground, like the name.
var logoMark = [8]string{
	"BB....OO...W.........",
	".BB....OO..W.........",
	"..BB....OO.W..LLLLLLL",
	"...BB....OOW.........",
	"...TT....PPW.........",
	"..TT....PP.W..GGGGGGG",
	".TT....PP..W.........",
	"TT....PP...W.........",
}

var logoColors = map[byte]output.Color{
	'B': logoBlue, 'L': logoBlue, 'G': logoGreen, 'T': logoTeal, 'O': logoOrange, 'P': logoPink,
}

// logoGap is the empty pixel columns between the mark and the name.
const logoGap = 3

// logoLetter is an 8x8 bitmap letter, one byte per pixel row, leftmost pixel in the most
// significant bit, and how far the next letter starts: less than 8 tucks it in.
type logoLetter struct {
	rows    [8]byte
	advance int
}

// logoName spells the name on two rows, "Tandem" over "Inbox", so the logo stays within
// 80 columns (docs/LLD-cli.md section 7). Tandem's letters are tandem-cli's own.
var logoName = [2][]logoLetter{
	{
		{[8]byte{0xFC, 0x30, 0x30, 0x30, 0x30, 0x30, 0x30, 0x00}, 5}, // T
		{[8]byte{0x00, 0x00, 0x3C, 0x06, 0x1E, 0x66, 0x3B, 0x00}, 8}, // a
		{[8]byte{0x00, 0x00, 0x7C, 0x66, 0x66, 0x66, 0x66, 0x00}, 8}, // n
		{[8]byte{0x0E, 0x06, 0x36, 0x6E, 0x66, 0x66, 0x3B, 0x00}, 8}, // d
		{[8]byte{0x00, 0x00, 0x3C, 0x66, 0x7E, 0x60, 0x3C, 0x00}, 8}, // e
		{[8]byte{0x00, 0x00, 0x7E, 0x6B, 0x6B, 0x6B, 0x6B, 0x00}, 8}, // m
	},
	{
		{[8]byte{0x7E, 0x18, 0x18, 0x18, 0x18, 0x18, 0x7E, 0x00}, 8}, // I
		{[8]byte{0x00, 0x00, 0x7C, 0x66, 0x66, 0x66, 0x66, 0x00}, 8}, // n
		{[8]byte{0x60, 0x60, 0x7C, 0x66, 0x66, 0x66, 0x7C, 0x00}, 8}, // b
		{[8]byte{0x00, 0x00, 0x3C, 0x66, 0x66, 0x66, 0x3C, 0x00}, 8}, // o
		{[8]byte{0x00, 0x00, 0x66, 0x3C, 0x18, 0x3C, 0x66, 0x00}, 8}, // x
	},
}

// logoHeight is the grid's height in pixels: the name's two rows of 8.
const logoHeight = 16

// logoPixels lays the mark, centred on the height of the name, beside the name. The name's
// pixels are 'N', which has no entry in logoColors: it keeps the terminal's own
// foreground, readable on a light theme and a dark one alike.
func logoPixels() [][]byte {
	markWidth := len(logoMark[0])
	nameX := markWidth + logoGap
	width := nameX
	for _, row := range logoName {
		x := nameX
		for _, letter := range row {
			x += letter.advance
		}
		if x > width {
			width = x
		}
	}
	grid := make([][]byte, logoHeight)
	for y := range grid {
		grid[y] = []byte(strings.Repeat(".", width))
	}
	top := (logoHeight - len(logoMark)) / 2
	for y, row := range logoMark {
		copy(grid[top+y], row)
	}
	for r, row := range logoName {
		x := nameX
		for _, letter := range row {
			for y := range 8 {
				for b := range 8 {
					if letter.rows[y]>>(7-b)&1 == 1 && x+b < width {
						grid[r*8+y][x+b] = 'N'
					}
				}
			}
			x += letter.advance
		}
	}
	return grid
}

// banner renders the logo as it rests, shown on top of the root command's help only. Each
// character cell holds two pixels stacked, which keeps them square. It stays out of the
// command's Long text on purpose: that text also feeds the generated Markdown reference,
// where neither the art nor its color codes belong. color is the caller's decision, the
// same gate every other colored output passes (docs/LLD-cli.md section 5).
func banner(color bool) string {
	return renderLogo(func(_ int, pixel byte) (output.Color, bool) {
		if !color {
			return "", true
		}
		return logoColors[pixel], true
	}) + "\n"
}

// The draw-in animation: short enough not to hold up someone who only wants a flag's name.
const (
	logoDrawTime   = 700 * time.Millisecond
	logoDrawFrames = 20
)

// logoSweep is the run of colors the name takes just behind the drawing front, the logo's
// own from blue to pink.
var logoSweep = []output.Color{
	"\033[38;5;33m", "\033[38;5;39m", "\033[38;5;38m", "\033[38;5;44m",
	"\033[38;5;43m", "\033[38;5;42m", "\033[38;5;76m", "\033[38;5;112m",
	"\033[38;5;178m", "\033[38;5;214m", "\033[38;5;209m", "\033[38;5;204m",
}

// cursorUp moves the cursor to the start of the logo's first line, to draw the next frame
// over the previous one: one line per two pixel rows.
var cursorUp = fmt.Sprintf("\033[%dA\r", logoHeight/2)

// writeBanner prints the logo. With color, it first draws it from left to right in
// logoDrawTime: a frame only ever adds pixels, so each one is written over the previous
// without clearing it, and the cursor stays visible, so an interrupted animation leaves
// the terminal as it was. Without color the output may not be a terminal at all, so the
// logo prints at rest at once. pause waits between frames (time.Sleep outside tests).
func writeBanner(w io.Writer, color bool, pause func(time.Duration)) {
	if color {
		for i := range logoDrawFrames {
			if i > 0 {
				_, _ = fmt.Fprint(w, cursorUp)
			}
			_, _ = fmt.Fprint(w, logoFrame(i))
			pause(logoDrawTime / logoDrawFrames)
		}
		_, _ = fmt.Fprint(w, cursorUp)
	}
	_, _ = fmt.Fprint(w, banner(color))
}

// logoFrame renders frame i of the draw-in: nothing right of the drawing front, the mark in
// its colors behind it, and the name and the bar lit by logoSweep for a few columns before
// they settle into the terminal's foreground. The front leaves the last column together
// with the sweep, so the last frame shows the logo at rest.
func logoFrame(i int) string {
	width := len(logoPixels()[0])
	front := (i + 1) * (width + len(logoSweep)) / logoDrawFrames
	return renderLogo(func(x int, pixel byte) (output.Color, bool) {
		if x > front {
			return "", false
		}
		if c, ok := logoColors[pixel]; ok {
			return c, true
		}
		if behind := front - x; behind < len(logoSweep) {
			return logoSweep[len(logoSweep)-1-behind], true
		}
		return "", true
	})
}

// renderLogo draws the pixel grid two rows per line. paint gives a pixel's color ("" for
// the terminal's foreground) and whether it is drawn at all. A cell takes one color, its
// top pixel's or else its bottom one's: the drawing never stacks two colors in one cell,
// which would need a background color as well.
func renderLogo(paint func(x int, pixel byte) (output.Color, bool)) string {
	grid := logoPixels()
	var b strings.Builder
	for y := 0; y < len(grid); y += 2 {
		var line strings.Builder
		for x, top := range grid[y] {
			bottom := grid[y+1][x]
			pixel := top
			if pixel == '.' {
				pixel = bottom
			}
			c, drawn := paint(x, pixel)
			if pixel == '.' || !drawn {
				line.WriteByte(' ')
				continue
			}
			cell := "█"
			switch {
			case bottom == '.':
				cell = "▀"
			case top == '.':
				cell = "▄"
			}
			line.WriteString(output.Colorize(cell, c, c != ""))
		}
		b.WriteString(strings.TrimRight(line.String(), " "))
		b.WriteByte('\n')
	}
	return b.String()
}
