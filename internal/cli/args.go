package cli

import (
	"flag"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
)

type gitcrawlRootArgs struct {
	GitHubTokenCommand           *string
	Config, Format               string
	JSON, Version, NoColor, Help bool
	Args                         []string
}

func (g *gitcrawlRootArgs) flags() *flag.FlagSet {
	fs := flag.NewFlagSet("gitcrawl", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Func("github-token-command", "absolute GitHub credential executable", func(value string) error {
		g.GitHubTokenCommand = &value
		return nil
	})
	fs.StringVar(&g.Config, "config", "", "config path")
	fs.StringVar(&g.Format, "format", "text", "output format: text, json, or log")
	fs.BoolVar(&g.JSON, "json", false, "write JSON output")
	fs.BoolVar(&g.Version, "version", false, "print version")
	fs.BoolVar(&g.NoColor, "no-color", false, "disable color")
	return fs
}

func (g *gitcrawlRootArgs) parse(args []string) error {
	fs := g.flags()
	prefix := args
	if end := slices.Index(args, "--"); end >= 0 {
		prefix = args[:end]
	}
	if slices.Contains(prefix, "--help") || slices.Contains(prefix, "-h") {
		g.Help = true
		for i := 0; i < len(prefix); i++ {
			arg := prefix[i]
			if arg == "--help" || arg == "-h" || arg == "help" || strings.TrimSpace(arg) == "" {
				continue
			}
			if name, ok := flagName(arg); ok {
				if len(g.Args) > 0 {
					break
				}
				if takesValue(fs.Lookup(name)) && i+1 < len(prefix) && !startsOption(fs, prefix[i+1]) {
					i++
				}
				continue
			}
			g.Args = append(g.Args, arg)
			if len(g.Args) == 2 {
				break
			}
		}
		if len(g.Args) > 0 && !knownHelpTopic(g.Args[0]) {
			g.Args = nil
		}
		return nil
	}
	if err := parseFlags(fs, args, true); err != nil {
		return err
	}
	g.Args = fs.Args()
	if g.Version && len(g.Args) != 0 {
		return usageErr(fmt.Errorf("--version takes no arguments"))
	}
	if len(g.Args) > 0 && g.Args[0] == "help" {
		g.Args = g.Args[1:]
		g.Help = true
		return checkPositionals("help", g.Args)
	}
	return nil
}

func takesValue(f *flag.Flag) bool {
	if f == nil {
		return false
	}
	b, ok := f.Value.(interface{ IsBoolFlag() bool })
	return !ok || !b.IsBoolFlag()
}

var (
	rootFlags = (&gitcrawlRootArgs{}).flags()
	longFlag  = regexp.MustCompile(`^--[A-Za-z][A-Za-z0-9-]*(=.*)?$`)
)

func startsOption(fs *flag.FlagSet, arg string) bool {
	if arg == "--" || longFlag.MatchString(arg) {
		return true
	}
	option, _, _ := strings.Cut(arg, "=")
	name, ok := flagName(option)
	return ok && (option == "-h" || option == "--help" || fs.Lookup(name) != nil || rootFlags.Lookup(name) != nil)
}

func allowsEmpty(command, name string) bool {
	return command == "configure" && name == "embed-base-url"
}

type flagHelp struct{ *flag.FlagSet }

func (*flagHelp) Error() string { return flag.ErrHelp.Error() }

func parseCommandArgs(fs *flag.FlagSet, args []string) error {
	if len(args) == 1 && args[0] == "--help" {
		return &flagHelp{fs}
	}
	return parseFlags(fs, args, false)
}

func checkPositionals(command string, args []string) error {
	for _, arg := range args {
		if strings.TrimSpace(arg) == "" {
			return usageErr(fmt.Errorf("%s received a blank positional argument. Supply a value or omit optional arguments", command))
		}
	}
	return nil
}

func parseFlags(fs *flag.FlagSet, args []string, root bool) error {
	normalized, err := scanFlagArgs(fs, args, root)
	if err != nil {
		return err
	}
	if err := fs.Parse(normalized); err != nil {
		if strings.HasPrefix(fs.Name(), "delivery ") {
			return usageErr(fmt.Errorf("invalid delivery flags. See gitcrawl help delivery"))
		}
		return usageErr(err)
	}
	return nil
}

func scanFlagArgs(fs *flag.FlagSet, args []string, root bool) ([]string, error) {
	var flags, positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			if root {
				return nil, usageErr(fmt.Errorf("put -- after the command name"))
			}
			flags = append(flags, arg)
			positional = append(positional, args[i+1:]...)
			break
		}
		raw, ok := flagName(arg)
		if !ok {
			if root {
				if strings.TrimSpace(arg) == "" {
					return nil, usageErr(fmt.Errorf("expected a nonblank command name"))
				}
				positional = args[i:]
				break
			}
			positional = append(positional, arg)
			continue
		}
		flags = append(flags, arg)
		name, value, inline := strings.Cut(raw, "=")
		f := fs.Lookup(name)
		if f == nil || (!inline && !takesValue(f)) {
			continue
		}
		option, _, _ := strings.Cut(arg, "=")
		if !inline {
			i++
			if i == len(args) || startsOption(fs, args[i]) {
				return nil, usageErr(fmt.Errorf("%s needs a value. Use %s=value for literal flag names or put positional arguments after --", option, option))
			}
			value = args[i]
			flags = append(flags, value)
		}
		if strings.TrimSpace(value) == "" && !(value == "" && allowsEmpty(fs.Name(), name)) {
			return nil, usageErr(fmt.Errorf("%s needs a value. Provide a nonblank value or omit the option", option))
		}
	}
	if !root {
		if err := checkPositionals(fs.Name(), positional); err != nil {
			return nil, err
		}
	}
	return append(flags, positional...), nil
}

func flagName(arg string) (string, bool) {
	if len(arg) >= 3 && arg[:2] == "--" {
		return arg[2:], true
	}
	if len(arg) >= 2 && arg[0] == '-' && arg[1] != '-' {
		return arg[1:], true
	}
	return "", false
}
