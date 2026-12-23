package cli

import (
	"fmt"
	"strings"
	"unicode"
)

func escapeLine(value string) string {
	return escapeControls(value, false)
}

func escapeText(value string) string {
	return escapeControls(strings.ReplaceAll(value, "\r\n", "\n"), true)
}

func escapeControls(value string, multiline bool) string {
	var out strings.Builder
	out.Grow(len(value))
	for _, r := range value {
		layout := multiline && (r == '\n' || r == '\t')
		if !layout && (unicode.IsControl(r) || r == '\u2028' || r == '\u2029') {
			fmt.Fprintf(&out, `\u%04x`, r)
		} else {
			out.WriteRune(r)
		}
	}
	return out.String()
}
