package lookupx

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/oarkflow/fh"
	"github.com/oarkflow/sse"
)

type bclContentRequest struct {
	Content string `json:"content"`
}

func registerAdminRoutes(app *fh.App, server *MultiServer) {
	app.Get("/admin/api/logs/stream", server.streamLogsFH)
	app.Get("/admin/api/config", server.getBCLConfigFH)
	app.Post("/admin/api/config/validate", server.validateBCLConfigFH)
	app.Put("/admin/api/config", server.saveBCLConfigFH)
	app.Get("/admin/api/indexes", server.listAdminIndexes)
	app.Get("/admin/api/indexes/:id/editor", server.getAdminIndexEditor)
	app.Put("/admin/api/indexes/:id/editor", server.updateAdminIndexEditor)
	app.Get("/admin/api/sql-files", server.listOrReadAdminSQLFile)
	app.Put("/admin/api/sql-files", server.saveAdminSQLFile)
	app.Post("/admin/api/sql-folders", server.createAdminSQLFolder)
	app.Get("/admin/api/users", server.auth.listAPIUsers)
	app.Post("/admin/api/users", server.auth.createAPIUser)
	app.Delete("/admin/api/users/:id", server.auth.disableAPIUser)
	app.Get("/admin/api/keys", server.auth.listAPIKeys)
	app.Post("/admin/api/keys", server.auth.createAPIKey)
	app.Post("/admin/api/keys/:id/rotate", server.auth.rotateAPIKey)
	app.Delete("/admin/api/keys/:id", server.auth.revokeAPIKey)
}

func (s *MultiServer) streamLogsFH(c fh.Ctx) error {
	if err := s.auth.requireAdmin(c, false); err != nil {
		return err
	}
	return sse.Handler(EnableLogStreaming(), sse.HandlerOptions{})(c)
}

func (s *MultiServer) getBCLConfigFH(c fh.Ctx) error {
	if err := s.auth.requireAdmin(c, false); err != nil {
		return err
	}
	if strings.TrimSpace(s.ConfigPath) == "" {
		return fhError(c, 404, "BCL configuration editing is disabled")
	}
	s.configMu.Lock()
	content, err := os.ReadFile(s.ConfigPath)
	s.configMu.Unlock()
	if err != nil {
		return fhError(c, 500, "could not read BCL configuration")
	}
	c.Set("Cache-Control", "no-store")
	etag := configETag(content)
	c.Set("ETag", etag)
	redacted := redactConfigContent(string(content))
	return c.JSON(map[string]any{"path": filepath.Base(s.ConfigPath), "content": redacted, "redacted": redacted != string(content), "etag": etag, "version": etag})
}

func (s *MultiServer) validateBCLConfigFH(c fh.Ctx) error {
	if err := s.auth.requireAdmin(c, true); err != nil {
		return err
	}
	if strings.TrimSpace(s.ConfigPath) == "" {
		return fhError(c, 404, "BCL configuration editing is disabled")
	}
	var req bclContentRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, "invalid BCL request")
	}
	if err := validateBCLContentAt(req.Content, filepath.Dir(s.ConfigPath)); err != nil {
		return fhError(c, 400, err.Error())
	}
	return c.JSON(map[string]any{"valid": true})
}

func (s *MultiServer) saveBCLConfigFH(c fh.Ctx) error {
	if err := s.auth.requireAdmin(c, true); err != nil {
		return err
	}
	if strings.TrimSpace(s.ConfigPath) == "" {
		return fhError(c, 404, "BCL configuration editing is disabled")
	}
	var req bclContentRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, "invalid BCL request")
	}
	if strings.Contains(req.Content, "[redacted]") {
		return fhError(c, 400, "content contains redacted placeholders; re-enter secret values before saving")
	}
	s.configMu.Lock()
	defer s.configMu.Unlock()
	if ifMatch := c.Get("If-Match"); ifMatch != "" {
		current, err := os.ReadFile(s.ConfigPath)
		if err == nil && configETag(current) != ifMatch {
			return fhError(c, 409, "config changed since it was loaded; reload and retry")
		}
	}
	if err := validateBCLContentAt(req.Content, filepath.Dir(s.ConfigPath)); err != nil {
		return fhError(c, 400, err.Error())
	}
	if err := writePrivateAtomic(s.ConfigPath, []byte(req.Content)); err != nil {
		return fhError(c, 500, "could not save BCL configuration")
	}
	etag := configETag([]byte(req.Content))
	c.Set("ETag", etag)
	s.recordAudit("config.save", actorOf(c), filepath.Base(s.ConfigPath), "ok")
	// Hot reload: swap the live manager atomically; restart only if the
	// reload itself fails (config file is saved either way).
	if s.Manager != nil {
		if err := ReloadBCL(c.Context(), s.Manager, s.ConfigPath, nil); err != nil {
			s.recordAudit("config.reload", actorOf(c), filepath.Base(s.ConfigPath), "failed")
			return c.JSON(map[string]any{"saved": true, "restart_required": true, "reload_error": safeErrorMessage(400, err.Error()), "etag": etag})
		}
		s.recordAudit("config.reload", actorOf(c), filepath.Base(s.ConfigPath), "ok")
		return c.JSON(map[string]any{"saved": true, "restart_required": false, "reloaded": true, "etag": etag})
	}
	return c.JSON(map[string]any{"saved": true, "restart_required": true, "etag": etag})
}

func validateBCLContent(content string) error {
	return validateBCLContentAt(content, "")
}

func validateBCLContentAt(content, baseDir string) error {
	if strings.TrimSpace(content) == "" || len(content) > 4<<20 {
		return os.ErrInvalid
	}
	cfg, err := ParseBCLBytes([]byte(content), nil)
	if err != nil {
		return err
	}
	if baseDir != "" {
		cfg.BaseDir, err = filepath.Abs(baseDir)
		if err != nil {
			return err
		}
	}
	// Side-effect free: parse + validate only. Building the manager here
	// created directories/files (sqlite DSN confinement, index dirs).
	if err := validateLookupXConfig(cfg, nil); err != nil {
		return err
	}
	for _, ds := range cfg.Datasources {
		queryFile := ds.QueryFile
		if ds.QuerySpec != nil && ds.QuerySpec.File != "" {
			queryFile = ds.QuerySpec.File
		}
		if strings.TrimSpace(queryFile) != "" && cfg.BaseDir != "" {
			if _, err := resolveConfigSQLFile(cfg.BaseDir, queryFile); err != nil {
				return err
			}
		}
	}
	return nil
}

func writePrivateAtomic(path string, data []byte) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".lookupx-config-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func configETag(content []byte) string {
	sum := sha256.Sum256(content)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}

var configSecretLine = regexp.MustCompile(`(?im)^([ \t]*(?:dsn|password|secret|token|api_key|auth)[ \t]+)"[^"]*"`)

// redactConfigContent masks secret values in BCL text for the admin API.
func redactConfigContent(content string) string {
	out := configSecretLine.ReplaceAllString(content, `$1"[redacted]"`)
	out = redactSecrets(out)
	// api_keys list entries
	if idx := strings.Index(out, "api_keys"); idx >= 0 {
		rest := out[idx:]
		if open := strings.Index(rest, "["); open >= 0 {
			if closeIdx := strings.Index(rest[open:], "]"); closeIdx >= 0 {
				segment := rest[open : open+closeIdx+1]
				quoted := regexp.MustCompile(`"[^"]*"`)
				out = out[:idx+open] + quoted.ReplaceAllString(segment, `"[redacted]"`) + out[idx+open+closeIdx+1:]
			}
		}
	}
	return out
}
