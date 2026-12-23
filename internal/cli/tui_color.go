package cli

import (
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
)

func (a *App) withTUIRenderer(run func() error) error {
	if !a.noColor {
		return run()
	}
	previous := lipgloss.DefaultRenderer()
	renderer := lipgloss.NewRenderer(a.Stdout)
	renderer.SetColorProfile(termenv.Ascii)
	lipgloss.SetDefaultRenderer(renderer)
	defer lipgloss.SetDefaultRenderer(previous)
	return run()
}
