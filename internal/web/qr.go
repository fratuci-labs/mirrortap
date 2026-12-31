package web

import (
	"errors"
	"fmt"
	"strings"

	"rsc.io/qr"
)

// RenderQRSVG generates a crisp, self-contained SVG QR code in pure Go (CGO_ENABLED=0).
func RenderQRSVG(payload string) (string, error) {
	payload = strings.TrimSpace(payload)
	if payload == "" {
		return "", errors.New("qr: empty payload")
	}
	code, err := qr.Encode(payload, qr.M)
	if err != nil {
		return "", err
	}
	const quiet = 4
	size := code.Size + quiet*2
	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" shape-rendering="crispEdges">`, size, size)
	fmt.Fprintf(&b, `<rect width="%d" height="%d" fill="#ffffff"/>`, size, size)
	b.WriteString(`<path fill="#000000" d="`)
	for y := 0; y < code.Size; y++ {
		for x := 0; x < code.Size; x++ {
			if code.Black(x, y) {
				fmt.Fprintf(&b, "M%d %dh1v1h-1z", x+quiet, y+quiet)
			}
		}
	}
	b.WriteString(`"/></svg>`)
	return b.String(), nil
}

// RenderQRTerminal renders an ASCII/UTF-8 half-block QR code for terminal display.
func RenderQRTerminal(payload string) (string, error) {
	payload = strings.TrimSpace(payload)
	if payload == "" {
		return "", errors.New("qr: empty payload")
	}
	code, err := qr.Encode(payload, qr.L)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	for y := -1; y <= code.Size; y += 2 {
		for x := -1; x <= code.Size; x++ {
			top := x >= 0 && x < code.Size && y >= 0 && y < code.Size && code.Black(x, y)
			bot := x >= 0 && x < code.Size && y+1 >= 0 && y+1 < code.Size && code.Black(x, y+1)
			switch {
			case top && bot:
				b.WriteString("█")
			case top && !bot:
				b.WriteString("▀")
			case !top && bot:
				b.WriteString("▄")
			default:
				b.WriteString(" ")
			}
		}
		b.WriteByte('\n')
	}
	return b.String(), nil
}
