package config

import (
	"encoding/json"
	"os"
	"strconv"
)

// DefaultPorts lists the default port of each Gondolier microservice.
const (
	PortArchivio  = 7104
	PortDoge      = 7102
	PortDogana    = 7101
	PortMurano    = 7107
	PortArsenale  = 7106
	PortCampanile = 7105
	PortVedetta   = 7109
	PortVaporetto = 7103
	PortConsiglio = 7108
	PortAncora    = 7110
	PortPiazza    = 7100
)

// Config holds service endpoints, ports, persistence, and feature flags for Gondolier.
type Config struct {
	Host                   string `json:"host"`
	DataDir                string `json:"dataDir"`
	PostgresURL            string `json:"postgresUrl,omitempty"`
	ConsiglioEnabled       bool   `json:"consiglioEnabled"`
	AuthEnabled            bool   `json:"authEnabled"`
	AuthToken              string `json:"authToken,omitempty"`
	TrustUserHeader        bool   `json:"trustUserHeader"`
	AnonymousRole          string `json:"anonymousRole,omitempty"`
	AuditRetentionDays     int    `json:"auditRetentionDays"`
	CORSAllowedOrigins     string `json:"corsAllowedOrigins,omitempty"`
	TLSCertFile            string `json:"tlsCertFile,omitempty"`
	TLSKeyFile             string `json:"tlsKeyFile,omitempty"`
	TLSCAFile              string `json:"tlsCaFile,omitempty"`
	TLSClientAuth          string `json:"tlsClientAuth,omitempty"`
	AncoraIntervalMs       int    `json:"ancoraIntervalMs"`
	DockerRegistryURL      string `json:"dockerRegistryUrl,omitempty"`
	DockerRegistryPullHost string `json:"dockerRegistryPullHost,omitempty"`
	DockerPollIntervalSec  int    `json:"dockerPollIntervalSec"`
	PrometheusURL          string `json:"prometheusUrl,omitempty"`

	// OIDC / OAuth2 configuration for Dogana
	OIDCEnabled      bool   `json:"oidcEnabled"`
	OIDCProviderType string `json:"oidcProviderType,omitempty"` // oidc (Keycloak/Dex/Google/Okta) or github
	OIDCIssuerURL    string `json:"oidcIssuerUrl,omitempty"`
	OIDCAuthURL      string `json:"oidcAuthUrl,omitempty"`
	OIDCTokenURL     string `json:"oidcTokenUrl,omitempty"`
	OIDCUserInfoURL  string `json:"oidcUserInfoUrl,omitempty"`
	OIDCClientID     string `json:"oidcClientId,omitempty"`
	OIDCClientSecret string `json:"oidcClientSecret,omitempty"`
	OIDCRedirectURL  string `json:"oidcRedirectUrl,omitempty"`
	OIDCScopes       string `json:"oidcScopes,omitempty"`
	OIDCGroupsClaim  string `json:"oidcGroupsClaim,omitempty"`
	OIDCAdminGroup   string `json:"oidcAdminGroup,omitempty"`
	SessionSecret    string `json:"sessionSecret,omitempty"`

	// Public Piazza URL and notification channel credentials (Campanile)
	PublicURL          string `json:"publicUrl,omitempty"`
	SMTPHost           string `json:"smtpHost,omitempty"`
	SMTPPort           int    `json:"smtpPort,omitempty"`
	SMTPUsername       string `json:"smtpUsername,omitempty"`
	SMTPPassword       string `json:"smtpPassword,omitempty"`
	SMTPFrom           string `json:"smtpFrom,omitempty"`
	SMTPTLSMode        string `json:"smtpTlsMode,omitempty"` // starttls, tls, none
	TelegramBotToken   string `json:"telegramBotToken,omitempty"`
	TelegramBaseURL    string `json:"telegramBaseUrl,omitempty"`
	ShutdownTimeoutSec int    `json:"shutdownTimeoutSec,omitempty"`

	ArchivioURL  string `json:"archivioUrl"`
	VaporettoURL string `json:"vaporettoUrl"`
	DogeURL      string `json:"dogeUrl"`
	DoganaURL    string `json:"doganaUrl"`
	CampanileURL string `json:"campanileUrl"`
	ArsenaleURL  string `json:"arsenaleUrl"`
	MuranoURL    string `json:"muranoUrl"`
	ConsiglioURL string `json:"consiglioUrl"`
	VedettaURL   string `json:"vedettaUrl"`
	AncoraURL    string `json:"ancoraUrl"`
	PiazzaURL    string `json:"piazzaUrl"`

	Ports ServicePorts `json:"ports"`
}

// ServicePorts stores bind ports for each microservice.
type ServicePorts struct {
	Archivio  int `json:"archivio"`
	Vaporetto int `json:"vaporetto"`
	Doge      int `json:"doge"`
	Dogana    int `json:"dogana"`
	Campanile int `json:"campanile"`
	Arsenale  int `json:"arsenale"`
	Murano    int `json:"murano"`
	Consiglio int `json:"consiglio"`
	Vedetta   int `json:"vedetta"`
	Ancora    int `json:"ancora"`
	Piazza    int `json:"piazza"`
}

// Default returns a Config populated with default ports and environment overrides.
func Default() Config {
	host := envStr("GONDOLIER_HOST", "127.0.0.1")
	ports := ServicePorts{
		Archivio:  envInt("GONDOLIER_ARCHIVIO_PORT", PortArchivio),
		Vaporetto: envInt("GONDOLIER_VAPORETTO_PORT", PortVaporetto),
		Doge:      envInt("GONDOLIER_DOGE_PORT", PortDoge),
		Dogana:    envInt("GONDOLIER_DOGANA_PORT", PortDogana),
		Campanile: envInt("GONDOLIER_CAMPANILE_PORT", PortCampanile),
		Arsenale:  envInt("GONDOLIER_ARSENALE_PORT", PortArsenale),
		Murano:    envInt("GONDOLIER_MURANO_PORT", PortMurano),
		Consiglio: envInt("GONDOLIER_CONSIGLIO_PORT", PortConsiglio),
		Vedetta:   envInt("GONDOLIER_VEDETTA_PORT", PortVedetta),
		Ancora:    envInt("GONDOLIER_ANCORA_PORT", PortAncora),
		Piazza:    envInt("GONDOLIER_PIAZZA_PORT", PortPiazza),
	}

	cfg := Config{
		Host:                   host,
		DataDir:                envStr("GONDOLIER_DATA_DIR", "./data"),
		PostgresURL:            envStr("GONDOLIER_POSTGRES_URL", ""),
		ConsiglioEnabled:       envBool("GONDOLIER_CONSIGLIO_ENABLED", true),
		AuthEnabled:            envBool("GONDOLIER_AUTH_ENABLED", false),
		AuthToken:              envStr("GONDOLIER_AUTH_TOKEN", ""),
		TrustUserHeader:        envBool("GONDOLIER_TRUST_USER_HEADER", false),
		AnonymousRole:          envStr("GONDOLIER_ANONYMOUS_ROLE", ""),
		AuditRetentionDays:     envInt("GONDOLIER_AUDIT_RETENTION_DAYS", 30),
		CORSAllowedOrigins:     envStr("GONDOLIER_CORS_ALLOWED_ORIGINS", ""),
		TLSCertFile:            envStr("GONDOLIER_TLS_CERT_FILE", ""),
		TLSKeyFile:             envStr("GONDOLIER_TLS_KEY_FILE", ""),
		TLSCAFile:              envStr("GONDOLIER_TLS_CA_FILE", ""),
		TLSClientAuth:          envStr("GONDOLIER_TLS_CLIENT_AUTH", "none"),
		AncoraIntervalMs:       envInt("GONDOLIER_ANCORA_INTERVAL_MS", 5000),
		ShutdownTimeoutSec:     envInt("GONDOLIER_SHUTDOWN_TIMEOUT_SEC", 5),
		DockerRegistryURL:      envStr("GONDOLIER_DOCKER_REGISTRY_URL", ""),
		DockerRegistryPullHost: envStr("GONDOLIER_DOCKER_REGISTRY_PULL_HOST", ""),
		DockerPollIntervalSec:  envInt("GONDOLIER_DOCKER_POLL_INTERVAL_SEC", 5),
		PrometheusURL:          envStr("GONDOLIER_PROMETHEUS_URL", ""),
		OIDCEnabled:            envBool("GONDOLIER_OIDC_ENABLED", false),
		OIDCProviderType:       envStr("GONDOLIER_OIDC_PROVIDER_TYPE", "oidc"),
		OIDCIssuerURL:          envStr("GONDOLIER_OIDC_ISSUER_URL", ""),
		OIDCAuthURL:            envStr("GONDOLIER_OIDC_AUTH_URL", ""),
		OIDCTokenURL:           envStr("GONDOLIER_OIDC_TOKEN_URL", ""),
		OIDCUserInfoURL:        envStr("GONDOLIER_OIDC_USERINFO_URL", ""),
		OIDCClientID:           envStr("GONDOLIER_OIDC_CLIENT_ID", ""),
		OIDCClientSecret:       envStr("GONDOLIER_OIDC_CLIENT_SECRET", ""),
		OIDCRedirectURL:        envStr("GONDOLIER_OIDC_REDIRECT_URL", ""),
		OIDCScopes:             envStr("GONDOLIER_OIDC_SCOPES", "openid profile email groups"),
		OIDCGroupsClaim:        envStr("GONDOLIER_OIDC_GROUPS_CLAIM", "groups"),
		OIDCAdminGroup:         envStr("GONDOLIER_OIDC_ADMIN_GROUP", "admin"),
		SessionSecret:          envStr("GONDOLIER_SESSION_SECRET", "gondolier-default-session-secret"),
		PublicURL:              envStr("GONDOLIER_PUBLIC_URL", ""),
		SMTPHost:               envStr("GONDOLIER_SMTP_HOST", ""),
		SMTPPort:               envInt("GONDOLIER_SMTP_PORT", 587),
		SMTPUsername:           envStr("GONDOLIER_SMTP_USERNAME", ""),
		SMTPPassword:           envStr("GONDOLIER_SMTP_PASSWORD", ""),
		SMTPFrom:               envStr("GONDOLIER_SMTP_FROM", ""),
		SMTPTLSMode:            envStr("GONDOLIER_SMTP_TLS_MODE", "starttls"),
		TelegramBotToken:       envStr("GONDOLIER_TELEGRAM_BOT_TOKEN", ""),
		TelegramBaseURL:        envStr("GONDOLIER_TELEGRAM_BASE_URL", "https://api.telegram.org"),
		Ports:                  ports,
	}
	cfg.ApplyHost(host)

	if path := os.Getenv("GONDOLIER_CONFIG"); path != "" {
		if raw, err := os.ReadFile(path); err == nil {
			_ = json.Unmarshal(raw, &cfg)
		}
	}
	return cfg
}

// ApplyHost sets Host and refreshes default service URLs (respecting explicit GONDOLIER_*_URL env vars).
func (c *Config) ApplyHost(host string) {
	c.Host = host
	scheme := "http"
	if c.TLSCertFile != "" && c.TLSKeyFile != "" {
		scheme = "https"
	}
	c.ArchivioURL = envStr("GONDOLIER_ARCHIVIO_URL", baseURL(scheme, host, c.Ports.Archivio))
	c.VaporettoURL = envStr("GONDOLIER_VAPORETTO_URL", baseURL(scheme, host, c.Ports.Vaporetto))
	c.DogeURL = envStr("GONDOLIER_DOGE_URL", baseURL(scheme, host, c.Ports.Doge))
	c.DoganaURL = envStr("GONDOLIER_DOGANA_URL", baseURL(scheme, host, c.Ports.Dogana))
	c.CampanileURL = envStr("GONDOLIER_CAMPANILE_URL", baseURL(scheme, host, c.Ports.Campanile))
	c.ArsenaleURL = envStr("GONDOLIER_ARSENALE_URL", baseURL(scheme, host, c.Ports.Arsenale))
	c.MuranoURL = envStr("GONDOLIER_MURANO_URL", baseURL(scheme, host, c.Ports.Murano))
	c.ConsiglioURL = envStr("GONDOLIER_CONSIGLIO_URL", baseURL(scheme, host, c.Ports.Consiglio))
	c.VedettaURL = envStr("GONDOLIER_VEDETTA_URL", baseURL(scheme, host, c.Ports.Vedetta))
	c.AncoraURL = envStr("GONDOLIER_ANCORA_URL", baseURL(scheme, host, c.Ports.Ancora))
	c.PiazzaURL = envStr("GONDOLIER_PIAZZA_URL", baseURL(scheme, host, c.Ports.Piazza))
}

func baseURL(scheme, host string, port int) string {
	if host == "" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return scheme + "://" + host + ":" + strconv.Itoa(port)
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		b, err := strconv.ParseBool(v)
		if err == nil {
			return b
		}
	}
	return def
}
