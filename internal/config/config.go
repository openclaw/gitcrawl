package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	crawlconfig "github.com/openclaw/crawlkit/config"
	crawlremote "github.com/openclaw/crawlkit/remote"
)

const (
	DefaultConfigEnv = "GITCRAWL_CONFIG"
	DefaultTokenEnv  = "GITHUB_TOKEN"
	DefaultOpenAIEnv = "OPENAI_API_KEY"
)

type Config struct {
	Version          int                    `toml:"version"`
	DBPath           string                 `toml:"db_path"`
	CacheDir         string                 `toml:"cache_dir"`
	VectorDir        string                 `toml:"vector_dir"`
	LogDir           string                 `toml:"log_dir"`
	Env              map[string]string      `toml:"env"`
	GitHub           GitHubConfig           `toml:"github"`
	OpenAI           OpenAIConfig           `toml:"openai"`
	EmbeddingBasis   string                 `toml:"embedding_basis"`
	VectorBackend    string                 `toml:"vector_backend"`
	TUI              TUIConfig              `toml:"tui"`
	Remote           crawlremote.Config     `toml:"remote"`
	CloudflareAccess CloudflareAccessConfig `toml:"cloudflare_access"`
}

// CloudflareAccessConfig names a human Access credential without storing it.
// Endpoint binds that credential to the configured remote API, including its path.
type CloudflareAccessConfig struct {
	Endpoint string `toml:"endpoint"`
	TokenEnv string `toml:"token_env"`
}

type GitHubConfig struct {
	TokenEnv string `toml:"token_env"`
}

type OpenAIConfig struct {
	APIKeyEnv       string `toml:"api_key_env"`
	SummaryModel    string `toml:"summary_model"`
	EmbedModel      string `toml:"embed_model"`
	EmbedBaseURL    string `toml:"embed_base_url"`
	EmbedDimensions int    `toml:"embed_dimensions"`
	BatchSize       int    `toml:"batch_size"`
	Concurrency     int    `toml:"concurrency"`
}

type TUIConfig struct {
	DefaultSort   string `toml:"default_sort"`
	DefaultLayout string `toml:"default_layout"`
}

type TokenResolution struct {
	Value  string
	Source string
}

var appConfig = crawlconfig.App{
	Name:          "gitcrawl",
	ConfigEnv:     DefaultConfigEnv,
	LegacyBaseDir: "~/.config/gitcrawl",
	PlatformDirs:  true,
}

func Default() Config {
	paths, err := appConfig.DefaultPaths()
	if err != nil {
		paths = crawlconfig.Paths{
			DBPath:   filepath.Join(homeDir(), ".config", "gitcrawl", "gitcrawl.db"),
			CacheDir: filepath.Join(homeDir(), ".config", "gitcrawl", "cache"),
			LogDir:   filepath.Join(homeDir(), ".config", "gitcrawl", "logs"),
		}
	} else {
		paths.DBPath = existingXDGArchive(paths.DBPath)
	}
	return Config{
		Version:        1,
		DBPath:         paths.DBPath,
		CacheDir:       paths.CacheDir,
		VectorDir:      defaultVectorDirForDB(paths.DBPath),
		LogDir:         paths.LogDir,
		EmbeddingBasis: "title_original",
		VectorBackend:  "exact",
		GitHub: GitHubConfig{
			TokenEnv: DefaultTokenEnv,
		},
		OpenAI: OpenAIConfig{
			APIKeyEnv:       DefaultOpenAIEnv,
			SummaryModel:    "gpt-5.4",
			EmbedModel:      "text-embedding-3-small",
			EmbedDimensions: 1024,
			BatchSize:       64,
			Concurrency:     2,
		},
		TUI: TUIConfig{
			DefaultSort:   "size",
			DefaultLayout: "columns",
		},
		Remote: crawlremote.Config{
			Mode:     crawlremote.ModeLocal,
			TokenEnv: crawlremote.DefaultTokenEnv,
		},
	}
}

func existingXDGArchive(current string) string {
	dataHome := strings.TrimSpace(os.Getenv("XDG_DATA_HOME"))
	if !filepath.IsAbs(dataHome) || !hasPOSIXParent(dataHome) {
		return current
	}
	preferred := strings.TrimRight(dataHome, "/") + "/gitcrawl/gitcrawl.db"
	if _, err := os.Lstat(preferred); os.IsNotExist(err) {
		previous := filepath.Join(dataHome, "gitcrawl", "gitcrawl.db")
		if info, err := os.Stat(previous); err == nil && info.Mode().IsRegular() {
			return previous
		}
	}
	if current != preferred {
		return current
	}
	info, err := os.Stat(dataHome)
	if err != nil || !info.IsDir() {
		return current
	}
	resolved, err := filepath.EvalSymlinks(dataHome)
	if err != nil {
		return current
	}
	if physical, err := os.Stat(resolved); err == nil && os.SameFile(info, physical) {
		return filepath.Join(resolved, "gitcrawl", "gitcrawl.db")
	}
	return current
}

func ResolvePath(flagPath string) string {
	path, err := appConfig.ResolveConfigPath(flagPath)
	if err != nil {
		return filepath.Join(homeDir(), ".config", "gitcrawl", "config.toml")
	}
	if strings.TrimSpace(flagPath) == "" && strings.TrimSpace(os.Getenv(DefaultConfigEnv)) == "" && isDanglingSymlink(path) {
		if legacy, ok, err := appConfig.LegacyPaths(); err == nil && ok && legacy.ConfigPath != path {
			if info, err := os.Stat(legacy.ConfigPath); err == nil && info.Mode().IsRegular() {
				return legacy.ConfigPath
			}
		}
	}
	return path
}

func isDanglingSymlink(path string) bool {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		return false
	}
	_, err = os.Stat(path)
	return os.IsNotExist(err)
}

func Load(path string) (Config, error) {
	cfg := Default()
	resolved := ResolvePath(path)
	if err := crawlconfig.LoadTOML(resolved, &cfg); err != nil {
		if os.IsNotExist(err) && isDanglingSymlink(resolved) {
			return Config{}, fmt.Errorf("config %q is a dangling symlink: repair its target or select another file with --config", resolved)
		}
		return Config{}, err
	}
	if err := cfg.Normalize(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func LoadRuntime(path string) (Config, error) {
	cfg, err := Load(path)
	if err != nil {
		return Config{}, err
	}
	if err := cfg.ApplyRuntimeEnv(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func Save(path string, cfg Config) error {
	if err := cfg.Normalize(); err != nil {
		return err
	}
	resolved := ResolvePath(path)
	return crawlconfig.WriteTOML(resolved, cfg, 0o600)
}

func EnsureRuntimeDirs(cfg Config) error {
	if err := crawlconfig.EnsureRuntimeDirs(crawlconfig.RuntimeConfig{
		DBPath:   cfg.DBPath,
		CacheDir: cfg.CacheDir,
		LogDir:   cfg.LogDir,
	}); err != nil {
		return err
	}
	if err := os.MkdirAll(crawlconfig.ExpandHome(cfg.VectorDir), 0o755); err != nil {
		return fmt.Errorf("create runtime dir %s: %w", cfg.VectorDir, err)
	}
	return nil
}

func (c *Config) Normalize() error {
	def := Default()
	vectorDirWasDefault := c.VectorDir == "" || expandHome(c.VectorDir) == expandHome(def.VectorDir)
	if c.Version == 0 {
		c.Version = def.Version
	}
	if c.DBPath == "" {
		c.DBPath = def.DBPath
	}
	if c.CacheDir == "" {
		c.CacheDir = def.CacheDir
	}
	if c.LogDir == "" {
		c.LogDir = def.LogDir
	}
	if c.GitHub.TokenEnv == "" {
		c.GitHub.TokenEnv = def.GitHub.TokenEnv
	}
	if c.OpenAI.APIKeyEnv == "" {
		c.OpenAI.APIKeyEnv = def.OpenAI.APIKeyEnv
	}
	if c.OpenAI.SummaryModel == "" {
		c.OpenAI.SummaryModel = def.OpenAI.SummaryModel
	}
	if c.OpenAI.EmbedModel == "" {
		c.OpenAI.EmbedModel = def.OpenAI.EmbedModel
	}
	c.OpenAI.EmbedBaseURL = strings.TrimSpace(c.OpenAI.EmbedBaseURL)
	if c.OpenAI.EmbedDimensions <= 0 {
		c.OpenAI.EmbedDimensions = def.OpenAI.EmbedDimensions
	}
	if c.OpenAI.BatchSize <= 0 {
		c.OpenAI.BatchSize = def.OpenAI.BatchSize
	}
	if c.OpenAI.Concurrency <= 0 {
		c.OpenAI.Concurrency = def.OpenAI.Concurrency
	}
	if c.EmbeddingBasis == "" {
		c.EmbeddingBasis = def.EmbeddingBasis
	}
	c.VectorBackend = strings.ToLower(strings.TrimSpace(c.VectorBackend))
	if c.VectorBackend == "" {
		c.VectorBackend = def.VectorBackend
	}
	if c.VectorBackend != "exact" && c.VectorBackend != "turbovec" {
		return fmt.Errorf("unsupported vector_backend %q", c.VectorBackend)
	}
	if c.TUI.DefaultSort == "" {
		c.TUI.DefaultSort = def.TUI.DefaultSort
	}
	if c.TUI.DefaultLayout == "" {
		c.TUI.DefaultLayout = def.TUI.DefaultLayout
	}
	c.Remote.Normalize()
	c.DBPath = expandHome(c.DBPath)
	if err := validateDatabasePath(c.DBPath); err != nil {
		return err
	}
	c.CacheDir = expandHome(c.CacheDir)
	if vectorDirWasDefault {
		c.VectorDir = defaultVectorDirForDB(c.DBPath)
	} else {
		c.VectorDir = expandHome(c.VectorDir)
	}
	c.LogDir = expandHome(c.LogDir)
	return nil
}

func (c *Config) ApplyRuntimeEnv() error {
	c.OpenAI.SummaryModel = c.envOrDefault("GITCRAWL_SUMMARY_MODEL", c.OpenAI.SummaryModel)
	c.OpenAI.EmbedModel = c.envOrDefault("GITCRAWL_EMBED_MODEL", c.OpenAI.EmbedModel)
	c.OpenAI.EmbedBaseURL = c.envOrDefault("GITCRAWL_EMBED_BASE_URL", c.OpenAI.EmbedBaseURL)
	c.VectorBackend = c.envOrDefault("GITCRAWL_VECTOR_BACKEND", c.VectorBackend)
	c.TUI.DefaultLayout = c.envOrDefault("GITCRAWL_TUI_LAYOUT", c.TUI.DefaultLayout)
	c.Remote.Mode = c.envOrDefault("GITCRAWL_REMOTE_MODE", c.Remote.Mode)
	c.Remote.Endpoint = c.envOrDefault("GITCRAWL_REMOTE_ENDPOINT", c.Remote.Endpoint)
	c.Remote.Archive = c.envOrDefault("GITCRAWL_REMOTE_ARCHIVE", c.Remote.Archive)
	c.Remote.TokenEnv = c.envOrDefault("GITCRAWL_REMOTE_TOKEN_ENV", c.Remote.TokenEnv)
	c.Remote.Normalize()
	vectorDirWasDefault := expandHome(c.VectorDir) == defaultVectorDirForDB(expandHome(c.DBPath))
	c.DBPath = expandHome(c.envOrDefault("GITCRAWL_DB_PATH", c.DBPath))
	if vectorDirWasDefault {
		c.VectorDir = defaultVectorDirForDB(c.DBPath)
	}
	c.VectorBackend = strings.ToLower(strings.TrimSpace(c.VectorBackend))
	if c.VectorBackend == "" {
		c.VectorBackend = "exact"
	}
	return validateDatabasePath(c.DBPath)
}

func validateDatabasePath(path string) error {
	if path == ":memory:" || strings.HasPrefix(path, "file:") {
		return fmt.Errorf("db_path requires a filesystem path; SQLite file: URIs and :memory: are unsupported")
	}
	return nil
}

func ResolveGitHubToken(cfg Config) TokenResolution {
	return cfg.resolveEnv(cfg.GitHub.TokenEnv)
}

func ResolveOpenAIKey(cfg Config) TokenResolution {
	return cfg.resolveEnv(cfg.OpenAI.APIKeyEnv)
}

func ResolveRemoteToken(cfg Config) TokenResolution {
	return cfg.resolveEnv(cfg.Remote.TokenEnv)
}

func (c Config) resolveEnv(primary string) TokenResolution {
	primary = strings.TrimSpace(primary)
	if primary == "" {
		return TokenResolution{}
	}
	if value := strings.TrimSpace(os.Getenv(primary)); value != "" {
		return TokenResolution{Value: value, Source: primary}
	}
	if value := c.configEnv(primary); value != "" {
		return TokenResolution{Value: value, Source: fmt.Sprintf("config.toml [env].%s", primary)}
	}
	return TokenResolution{}
}

func (c Config) envOrDefault(primary, fallback string) string {
	if resolved := c.resolveEnv(primary); resolved.Value != "" {
		return resolved.Value
	}
	return fallback
}

func (c Config) configEnv(primary string) string {
	return strings.TrimSpace(c.Env[primary])
}

func expandHome(path string) string {
	return crawlconfig.ExpandHome(path)
}

func defaultVectorDirForDB(dbPath string) string {
	dir, _ := filepath.Split(expandHome(dbPath))
	if hasPOSIXParent(dir) {
		return dir + "vectors"
	}
	return filepath.Join(dir, "vectors")
}

func hasPOSIXParent(path string) bool {
	return filepath.Separator == '/' && strings.Contains("/"+path+"/", "/../")
}

func homeDir() string {
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return home
	}
	return "."
}
