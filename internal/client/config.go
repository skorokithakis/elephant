// Package client loads provider configuration and manages per-server storage.
package client

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/skorokithakis/elephant/internal/operator"
)

const maxConfigBytes = 1 << 20

// Config is the provider's file configuration.
type Config struct {
	Servers []ServerConfig
}

// ServerConfig describes one operator server and its storage allocation.
type ServerConfig struct {
	URL                    string
	PublicKey              ed25519.PublicKey
	StorageDir             string
	AllocatedBytes         int64
	UploadBytesPerSecond   int64
	DownloadBytesPerSecond int64
	ListenAddress          string
}

type rawConfig struct {
	Servers *[]rawServer `json:"servers"`
}

type rawServer struct {
	URL                    *string         `json:"url"`
	PublicKey              json.RawMessage `json:"public_key"`
	StorageDir             *string         `json:"storage_dir"`
	AllocatedBytes         *int64          `json:"allocated_bytes"`
	UploadBytesPerSecond   *int64          `json:"upload_bytes_per_second"`
	DownloadBytesPerSecond *int64          `json:"download_bytes_per_second"`
	ListenAddress          *string         `json:"listen_address"`
}

// LoadConfig reads and validates a provider configuration file.
func LoadConfig(configPath string) (Config, error) {
	if configPath == "" {
		return Config{}, errors.New("configuration path is required")
	}
	absoluteConfig, err := filepath.Abs(configPath)
	if err != nil {
		return Config{}, fmt.Errorf("resolve configuration path: %w", err)
	}
	data, err := readBoundedFile(absoluteConfig, maxConfigBytes)
	if err != nil {
		return Config{}, fmt.Errorf("read configuration: %w", err)
	}
	var raw rawConfig
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return Config{}, fmt.Errorf("decode configuration: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return Config{}, errors.New("configuration has trailing JSON")
		}
		return Config{}, fmt.Errorf("decode configuration: %w", err)
	}
	if raw.Servers == nil {
		return Config{}, errors.New("configuration is missing servers")
	}
	if len(*raw.Servers) == 0 {
		return Config{}, errors.New("configuration must contain at least one server")
	}

	configDirectory := filepath.Dir(absoluteConfig)
	config := Config{Servers: make([]ServerConfig, 0, len(*raw.Servers))}
	seenURLs := make(map[string]int)
	seenListeners := make(map[string]int)
	for index, rawEntry := range *raw.Servers {
		entry, err := validateRawServer(rawEntry, configDirectory)
		if err != nil {
			return Config{}, fmt.Errorf("server %d: %w", index+1, err)
		}
		if previous, duplicate := seenURLs[entry.URL]; duplicate {
			return Config{}, fmt.Errorf("server %d duplicates server %d URL %s", index+1, previous+1, entry.URL)
		}
		seenURLs[entry.URL] = index
		if entry.ListenAddress != "" {
			_, port, _ := net.SplitHostPort(entry.ListenAddress)
			if port != "0" {
				if previous, duplicate := seenListeners[entry.ListenAddress]; duplicate {
					return Config{}, fmt.Errorf("server %d duplicates server %d listen address %s", index+1, previous+1, entry.ListenAddress)
				}
				seenListeners[entry.ListenAddress] = index
			}
		}
		for previousIndex, previous := range config.Servers {
			if pathsOverlap(previous.StorageDir, entry.StorageDir) {
				return Config{}, fmt.Errorf(
					"server %d storage directory %s overlaps server %d storage directory %s",
					index+1, entry.StorageDir, previousIndex+1, previous.StorageDir)
			}
		}
		config.Servers = append(config.Servers, entry)
	}
	return config, nil
}

func readBoundedFile(filePath string, maxBytes int64) ([]byte, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", filePath)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%s is larger than %d bytes", filePath, maxBytes)
	}
	return data, nil
}

func validateRawServer(raw rawServer, configDirectory string) (ServerConfig, error) {
	if raw.URL == nil || raw.StorageDir == nil || raw.AllocatedBytes == nil ||
		raw.UploadBytesPerSecond == nil || raw.DownloadBytesPerSecond == nil || raw.ListenAddress == nil {
		return ServerConfig{}, errors.New("missing a required field")
	}
	serverURL, err := canonicalServerURL(*raw.URL)
	if err != nil {
		return ServerConfig{}, err
	}
	var publicKey ed25519.PublicKey
	if len(raw.PublicKey) > 0 {
		var encoded *string
		if err := json.Unmarshal(raw.PublicKey, &encoded); err != nil || encoded == nil {
			return ServerConfig{}, errors.New("public_key must be a string")
		}
		publicKey, err = operator.ParsePublicKey(*encoded)
		if err != nil {
			return ServerConfig{}, err
		}
	}
	if *raw.StorageDir == "" {
		return ServerConfig{}, errors.New("storage_dir is required")
	}
	storageDir := *raw.StorageDir
	if !filepath.IsAbs(storageDir) {
		storageDir = filepath.Join(configDirectory, storageDir)
	}
	storageDir, err = canonicalPath(storageDir)
	if err != nil {
		return ServerConfig{}, fmt.Errorf("resolve storage_dir: %w", err)
	}
	if *raw.AllocatedBytes <= 0 {
		return ServerConfig{}, errors.New("allocated_bytes must be positive")
	}
	if *raw.UploadBytesPerSecond <= 0 {
		return ServerConfig{}, errors.New("upload_bytes_per_second must be positive")
	}
	if *raw.DownloadBytesPerSecond <= 0 {
		return ServerConfig{}, errors.New("download_bytes_per_second must be positive")
	}
	listenAddress, err := canonicalListenAddress(*raw.ListenAddress)
	if err != nil {
		return ServerConfig{}, err
	}
	return ServerConfig{
		URL:                    serverURL,
		PublicKey:              publicKey,
		StorageDir:             storageDir,
		AllocatedBytes:         *raw.AllocatedBytes,
		UploadBytesPerSecond:   *raw.UploadBytesPerSecond,
		DownloadBytesPerSecond: *raw.DownloadBytesPerSecond,
		ListenAddress:          listenAddress,
	}, nil
}

func canonicalServerURL(raw string) (string, error) {
	if strings.ContainsAny(raw, "?#") {
		return "", fmt.Errorf("server URL %q must not contain a query or fragment", raw)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid server URL %q: %w", raw, err)
	}
	if !strings.EqualFold(parsed.Scheme, "https") {
		return "", fmt.Errorf("server URL %q must use https", raw)
	}
	if parsed.Opaque != "" || parsed.User != nil || parsed.Hostname() == "" {
		return "", fmt.Errorf("invalid server URL %q", raw)
	}
	port := parsed.Port()
	if port != "" {
		portNumber, err := strconv.Atoi(port)
		if err != nil || portNumber < 1 || portNumber > 65535 {
			return "", fmt.Errorf("invalid server URL port %q", port)
		}
		if portNumber == 443 {
			port = ""
		} else {
			port = strconv.Itoa(portNumber)
		}
	}
	hostname := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
	if address := net.ParseIP(hostname); address != nil {
		hostname = address.String()
	}
	if hostname == "" {
		return "", fmt.Errorf("invalid server URL %q", raw)
	}
	host := hostname
	if strings.Contains(hostname, ":") {
		host = "[" + hostname + "]"
	}
	if port != "" {
		host += ":" + port
	}
	parsed.Host = host
	parsed.Scheme = "https"
	cleanedPath := path.Clean(parsed.Path)
	if cleanedPath == "/" || cleanedPath == "." {
		cleanedPath = ""
	}
	parsed.Path = cleanedPath
	parsed.RawPath = ""
	return parsed.String(), nil
}

func canonicalListenAddress(address string) (string, error) {
	if address == "" {
		return "", errors.New("listen_address is required")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", fmt.Errorf("invalid listen_address %q: %w", address, err)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 0 || portNumber > 65535 {
		return "", fmt.Errorf("invalid listen_address port %q", port)
	}
	if addressValue := net.ParseIP(host); addressValue != nil {
		host = addressValue.String()
	} else if strings.EqualFold(host, "localhost") {
		host = "localhost"
	} else if host != "" {
		return "", fmt.Errorf("invalid listen_address host %q", host)
	}
	return net.JoinHostPort(host, strconv.Itoa(portNumber)), nil
}

func canonicalPath(filePath string) (string, error) {
	absolute, err := filepath.Abs(filePath)
	if err != nil {
		return "", err
	}
	return resolveRealPath(absolute, 0)
}

func resolveRealPath(filePath string, depth int) (string, error) {
	if depth > 255 {
		return "", errors.New("too many symlinks")
	}
	resolved, err := filepath.EvalSymlinks(filePath)
	if err == nil {
		return resolved, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	info, lstatErr := os.Lstat(filePath)
	if lstatErr == nil && info.Mode()&os.ModeSymlink != 0 {
		target, readErr := os.Readlink(filePath)
		if readErr != nil {
			return "", readErr
		}
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(filePath), target)
		}
		return resolveRealPath(target, depth+1)
	}
	if lstatErr != nil && !errors.Is(lstatErr, fs.ErrNotExist) {
		return "", lstatErr
	}
	parent := filepath.Dir(filePath)
	if parent == filePath {
		return filepath.Clean(filePath), nil
	}
	resolvedParent, err := resolveRealPath(parent, depth)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolvedParent, filepath.Base(filePath)), nil
}

func pathsOverlap(first, second string) bool {
	return pathContains(first, second) || pathContains(second, first)
}

func pathContains(parent, child string) bool {
	relative, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	return relative == "." || (relative != ".." &&
		!strings.HasPrefix(relative, ".."+string(filepath.Separator)))
}
