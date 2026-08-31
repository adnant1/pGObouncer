package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"strings"
	"time"

	"github.com/adnant1/pgobouncer/internal/proxy"
)

type applicationConfig struct {
	ListenAddress string
	AdminAddress  string
	LogLevel      slog.Level
	LogFormat     string
	Proxy         proxy.Config
}

type configurationValues struct {
	Listen                  string `json:"listen"`
	AdminListen             string `json:"admin_listen"`
	Backend                 string `json:"backend"`
	BackendDatabase         string `json:"backend_database"`
	BackendUser             string `json:"backend_user"`
	BackendPassword         string `json:"backend_password"`
	ClientAuth              string `json:"client_auth"`
	ClientSCRAMVerifierFile string `json:"client_scram_verifier_file"`
	DialTimeout             string `json:"dial_timeout"`
	MaxMessageSize          uint64 `json:"max_message_size"`
	ProtocolDebug           bool   `json:"protocol_debug"`
	MaxBackends             int    `json:"max_backends"`
	MaxClients              int    `json:"max_clients"`
	MaxPoolWaiters          int    `json:"max_pool_waiters"`
	PoolAcquireTimeout      string `json:"pool_acquire_timeout"`
	DrainTimeout            string `json:"drain_timeout"`
	LogLevel                string `json:"log_level"`
	LogFormat               string `json:"log_format"`
}

func loadConfiguration(arguments []string, backendPassword string) (applicationConfig, error) {
	values := defaultConfigurationValues(backendPassword)
	// Find and load the file before defining flag defaults so explicit flags
	// naturally override values from that file.
	configPath, err := findConfigPath(arguments)
	if err != nil {
		return applicationConfig{}, err
	}
	if configPath != "" {
		if err := loadConfigurationFile(configPath, &values); err != nil {
			return applicationConfig{}, fmt.Errorf("load configuration file: %w", err)
		}
	}

	flags := flag.NewFlagSet("pgobouncer", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&configPath, "config", configPath, "path to a JSON configuration file")
	flags.StringVar(&values.Listen, "listen", values.Listen, "address on which to accept PostgreSQL clients")
	flags.StringVar(&values.AdminListen, "admin-listen", values.AdminListen, "address for health and metrics HTTP endpoints")
	flags.StringVar(&values.Backend, "backend", values.Backend, "PostgreSQL server address")
	flags.StringVar(&values.BackendDatabase, "backend-database", values.BackendDatabase, "PostgreSQL database used by backend connections")
	flags.StringVar(&values.BackendUser, "backend-user", values.BackendUser, "PostgreSQL user used by backend connections")
	flags.StringVar(&values.BackendPassword, "backend-password", values.BackendPassword, "PostgreSQL password used by backend connections")
	flags.StringVar(&values.ClientAuth, "client-auth", values.ClientAuth, "client authentication mode: trust or scram-sha-256")
	flags.StringVar(&values.ClientSCRAMVerifierFile, "client-scram-verifier-file", values.ClientSCRAMVerifierFile, "path to the client SCRAM verifier file")
	flags.StringVar(&values.DialTimeout, "dial-timeout", values.DialTimeout, "timeout for connecting to PostgreSQL")
	flags.Uint64Var(&values.MaxMessageSize, "max-message-size", values.MaxMessageSize, "maximum PostgreSQL message size in bytes")
	flags.BoolVar(&values.ProtocolDebug, "protocol-debug", values.ProtocolDebug, "log PostgreSQL message types and sizes")
	flags.IntVar(&values.MaxBackends, "max-backends", values.MaxBackends, "maximum number of PostgreSQL backend connections")
	flags.IntVar(&values.MaxClients, "max-clients", values.MaxClients, "maximum number of concurrent client connections")
	flags.IntVar(&values.MaxPoolWaiters, "max-pool-waiters", values.MaxPoolWaiters, "maximum number of clients waiting for a backend")
	flags.StringVar(&values.PoolAcquireTimeout, "pool-acquire-timeout", values.PoolAcquireTimeout, "maximum time to wait for a PostgreSQL backend")
	flags.StringVar(&values.DrainTimeout, "drain-timeout", values.DrainTimeout, "maximum time to drain active transactions during shutdown")
	flags.StringVar(&values.LogLevel, "log-level", values.LogLevel, "structured log level: debug, info, warn, or error")
	flags.StringVar(&values.LogFormat, "log-format", values.LogFormat, "log output format: json or text")
	if err := flags.Parse(arguments); err != nil {
		return applicationConfig{}, err
	}
	if flags.NArg() != 0 {
		return applicationConfig{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	return values.applicationConfig()
}

func defaultConfigurationValues(backendPassword string) configurationValues {
	return configurationValues{
		Listen:             "127.0.0.1:6432",
		AdminListen:        "127.0.0.1:8080",
		Backend:            "127.0.0.1:5432",
		BackendDatabase:    "pgobouncer",
		BackendUser:        "pgobouncer",
		BackendPassword:    backendPassword,
		ClientAuth:         string(proxy.ClientAuthTrust),
		DialTimeout:        "5s",
		MaxMessageSize:     proxy.DefaultMaxMessageSize,
		MaxBackends:        10,
		MaxClients:         100,
		MaxPoolWaiters:     100,
		PoolAcquireTimeout: "30s",
		DrainTimeout:       "30s",
		LogLevel:           "info",
		LogFormat:          "json",
	}
}

func findConfigPath(arguments []string) (string, error) {
	var configPath string
	for index := 0; index < len(arguments); index++ {
		argument := arguments[index]
		if strings.HasPrefix(argument, "-config=") || strings.HasPrefix(argument, "--config=") {
			_, path, _ := strings.Cut(argument, "=")
			if path == "" {
				return "", errors.New("configuration file path is empty")
			}
			if configPath != "" {
				return "", errors.New("configuration file flag may only be specified once")
			}
			configPath = path
			continue
		}
		if argument == "-config" || argument == "--config" {
			if index+1 >= len(arguments) || arguments[index+1] == "" {
				return "", errors.New("configuration file path is missing")
			}
			if configPath != "" {
				return "", errors.New("configuration file flag may only be specified once")
			}
			configPath = arguments[index+1]
			index++
		}
	}
	return configPath, nil
}

func loadConfigurationFile(path string, values *configurationValues) error {
	fileInfo, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if fileInfo.Mode()&os.ModeSymlink != 0 || !fileInfo.Mode().IsRegular() {
		return errors.New("configuration file must be a regular file and not a symbolic link")
	}
	if fileInfo.Mode().Perm()&0o077 != 0 {
		return errors.New("configuration file must not be accessible by group or other users")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(fileInfo, openedInfo) {
		return errors.New("configuration file changed while it was being opened")
	}
	if openedInfo.Size() > 1024*1024 {
		return errors.New("configuration file exceeds 1 MiB")
	}

	decoder := json.NewDecoder(io.LimitReader(file, 1024*1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(values); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("configuration file must contain one JSON object")
	}
	return nil
}

func (values configurationValues) applicationConfig() (applicationConfig, error) {
	if err := validateTCPAddress("listen", values.Listen); err != nil {
		return applicationConfig{}, err
	}
	if err := validateTCPAddress("admin listen", values.AdminListen); err != nil {
		return applicationConfig{}, err
	}
	if values.ClientAuth == string(proxy.ClientAuthTrust) {
		if err := validateLoopbackAddress(values.Listen); err != nil {
			return applicationConfig{}, fmt.Errorf("trust authentication: %w", err)
		}
	}
	dialTimeout, err := time.ParseDuration(values.DialTimeout)
	if err != nil {
		return applicationConfig{}, fmt.Errorf("parse dial timeout: %w", err)
	}
	poolAcquireTimeout, err := time.ParseDuration(values.PoolAcquireTimeout)
	if err != nil {
		return applicationConfig{}, fmt.Errorf("parse pool acquisition timeout: %w", err)
	}
	drainTimeout, err := time.ParseDuration(values.DrainTimeout)
	if err != nil {
		return applicationConfig{}, fmt.Errorf("parse drain timeout: %w", err)
	}
	if values.MaxMessageSize > math.MaxInt32 {
		return applicationConfig{}, fmt.Errorf("maximum message size must not exceed %d", math.MaxInt32)
	}
	var logLevel slog.Level
	if err := logLevel.UnmarshalText([]byte(values.LogLevel)); err != nil {
		return applicationConfig{}, fmt.Errorf("parse log level: %w", err)
	}
	if values.ProtocolDebug && logLevel > slog.LevelDebug {
		logLevel = slog.LevelDebug
	}
	if values.LogFormat != "json" && values.LogFormat != "text" {
		return applicationConfig{}, fmt.Errorf("unsupported log format %q", values.LogFormat)
	}

	return applicationConfig{
		ListenAddress: values.Listen,
		AdminAddress:  values.AdminListen,
		LogLevel:      logLevel,
		LogFormat:     values.LogFormat,
		Proxy: proxy.Config{
			BackendAddress:          values.Backend,
			BackendDatabase:         values.BackendDatabase,
			BackendUser:             values.BackendUser,
			BackendPassword:         values.BackendPassword,
			ClientAuthMode:          proxy.ClientAuthMode(values.ClientAuth),
			ClientSCRAMVerifierFile: values.ClientSCRAMVerifierFile,
			DialTimeout:             dialTimeout,
			MaxMessageSize:          values.MaxMessageSize,
			ProtocolDebug:           values.ProtocolDebug,
			MaxBackends:             values.MaxBackends,
			MaxClients:              values.MaxClients,
			MaxPoolWaiters:          values.MaxPoolWaiters,
			PoolAcquireTimeout:      poolAcquireTimeout,
			DrainTimeout:            drainTimeout,
		},
	}, nil
}

func validateTCPAddress(name, address string) error {
	if address == "" {
		return fmt.Errorf("%s address is required", name)
	}
	if _, _, err := net.SplitHostPort(address); err != nil {
		return fmt.Errorf("parse %s address: %w", name, err)
	}
	return nil
}

func validateLoopbackAddress(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	if host == "" {
		return errors.New("listen address must name a loopback host")
	}
	addresses, err := net.LookupIP(host)
	if err != nil {
		return fmt.Errorf("resolve listen host: %w", err)
	}
	if len(addresses) == 0 {
		return errors.New("listen host resolved to no addresses")
	}
	for _, resolvedAddress := range addresses {
		if !resolvedAddress.IsLoopback() {
			return fmt.Errorf("listen host resolves to non-loopback address %s", resolvedAddress)
		}
	}
	return nil
}
