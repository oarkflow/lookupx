package lookupx

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/oarkflow/fh"
	"github.com/oarkflow/fh/mw/apikey"
	"github.com/oarkflow/fh/mw/session"
	"github.com/oarkflow/fh/pkg/storage/kv"
)

const (
	apiUserRegistryKey = "lookupx_api_users"
	// Legacy scopes (back-compat): lookup:read -> search:read only;
	// lookup:write -> all scopes below (it previously allowed everything).
	readScope  = "lookup:read"
	writeScope = "lookup:write"
	// Split scopes for new keys.
	ScopeSearchRead      = "search:read"
	ScopeDocsWrite       = "docs:write"
	ScopeIndexAdmin      = "index:admin"
	ScopeDatasourceAdmin = "datasource:admin"
)

var allScopes = []string{ScopeSearchRead, ScopeDocsWrite, ScopeIndexAdmin, ScopeDatasourceAdmin}

// expandScopes maps legacy scopes to split scopes.
func expandScopes(scopes []string) map[string]bool {
	set := make(map[string]bool, len(scopes))
	for _, scope := range scopes {
		switch scope {
		case readScope:
			set[ScopeSearchRead] = true
		case writeScope:
			for _, s := range allScopes {
				set[s] = true
			}
		default:
			set[scope] = true
		}
	}
	return set
}

// requiredScopeFor classifies a request. DSN-accepting and datasource
// endpoints require datasource:admin; index lifecycle requires index:admin;
// document mutations require docs:write; reads/search require search:read.
func requiredScopeFor(method, path string) string {
	p := strings.TrimSuffix(path, "/")
	switch {
	case p == "/v1/infer-columns" || p == "/v1/auto-index":
		return ScopeDatasourceAdmin
	case strings.HasSuffix(p, "/reload-sql") || strings.HasSuffix(p, "/reload-table") ||
		strings.HasSuffix(p, "/reload-file") || strings.HasSuffix(p, "/reload") ||
		strings.HasSuffix(p, "/reload-async") || strings.HasSuffix(p, "/rebuild"):
		return ScopeDatasourceAdmin
	case p == "/v1/plan" || strings.HasSuffix(p, "/plan"):
		return ScopeIndexAdmin
	case strings.Contains(p, "/replication/"):
		return ScopeIndexAdmin
	case strings.Contains(p, "/percolator/queries"):
		if method == "GET" || method == "HEAD" {
			return ScopeSearchRead
		}
		return ScopeDocsWrite
	case strings.HasSuffix(p, "/percolator/match"):
		return ScopeSearchRead
	case strings.Contains(p, "/docs/") || strings.HasSuffix(p, "/bulk") || strings.HasSuffix(p, "/delete-by-query"):
		if method == "GET" || method == "HEAD" {
			return ScopeSearchRead
		}
		return ScopeDocsWrite
	case method == "GET" || method == "HEAD" || method == "OPTIONS":
		return ScopeSearchRead
	case strings.HasSuffix(p, "/search") || strings.HasSuffix(p, "/count") ||
		strings.HasSuffix(p, "/validate") || strings.HasSuffix(p, "/analyze") ||
		strings.HasSuffix(p, "/suggest") || p == "/v1/msearch" || strings.HasSuffix(p, "/export"):
		return ScopeSearchRead
	case p == "/v1/indexes" || strings.HasPrefix(p, "/v1/aliases") ||
		strings.HasSuffix(p, "/freeze") || strings.HasSuffix(p, "/persist") ||
		strings.HasSuffix(p, "/compact") || strings.HasSuffix(p, "/repair") ||
		strings.HasSuffix(p, "/restore") || strings.HasSuffix(p, "/snapshot") ||
		strings.HasSuffix(p, "/close") || strings.HasSuffix(p, "/open") ||
		strings.HasSuffix(p, "/reindex") || strings.HasSuffix(p, "/clone") ||
		strings.Contains(p, "/tasks/"):
		return ScopeIndexAdmin
	default:
		return ScopeIndexAdmin
	}
}

// indexIDFromPath extracts {id} from /v1/indexes/{id}/... paths.
func indexIDFromPath(path string) string {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) >= 3 && parts[0] == "v1" && parts[1] == "indexes" {
		return parts[2]
	}
	return ""
}

type APIUser struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Enabled bool     `json:"enabled"`
	Scopes  []string `json:"scopes"`
	// Indexes restricts the user (and their keys) to these index IDs/aliases.
	// Empty means all indexes.
	Indexes   []string  `json:"indexes,omitempty"`
	Tenant    string    `json:"tenant,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type createAPIUserRequest struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Scopes  []string `json:"scopes"`
	Indexes []string `json:"indexes,omitempty"`
	Tenant  string   `json:"tenant,omitempty"`
}

type createAPIKeyRequest struct {
	UserID     string   `json:"user_id"`
	Name       string   `json:"name"`
	ExpiresAt  string   `json:"expires_at"`
	AllowedIPs []string `json:"allowed_ips"`
}

var safeRegistryID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func (a *adminAuth) initRegistry(server *MultiServer) error {
	root := server.DataDir
	if strings.TrimSpace(root) == "" {
		root = filepath.Join("data", "indexes")
	}
	// Keep credentials and API key metadata inside the configured data root.
	// Removing LOOKUPX_DATA_DIR then fully resets the local auth state too.
	store, err := kv.NewFileStore(filepath.Join(root, "auth"))
	if err != nil {
		return fmt.Errorf("open private auth store: %w", err)
	}
	a.registry = store
	a.keys = make(map[string]apikey.KeyRecord)
	a.users = make(map[string]APIUser)

	if raw, ok, err := store.Get("registry"); err != nil {
		return err
	} else if ok {
		var records []apikey.KeyRecord
		if err := json.Unmarshal(raw, &records); err != nil {
			return fmt.Errorf("read API key registry: %w", err)
		}
		for _, rec := range records {
			a.keys[rec.ID] = rec
		}
	}
	// Import configured bootstrap keys additively. This lets an operator add a
	// key in .env after first boot; durable registry entries remain manageable
	// through the admin page and are never silently removed on restart.
	keysChanged := false
	adminUser := server.AdminUser
	if adminUser == "" {
		adminUser = "admin"
	}
	for _, key := range server.APIKeys {
		if key == "" {
			continue
		}
		hash := apikey.HashKey(key)
		id := "bootstrap_" + hash[:16]
		if _, exists := a.keys[id]; exists {
			continue
		}
		a.keys[id] = apikey.KeyRecord{ID: id, Name: "Configured bootstrap key", Hash: hash, SubjectID: adminUser, Scopes: append([]string(nil), allScopes...)}
		keysChanged = true
	}
	if keysChanged || a.keys == nil {
		if err := a.saveKeysLocked(); err != nil {
			return err
		}
	}
	if raw, ok, err := store.Get(apiUserRegistryKey); err != nil {
		return err
	} else if ok {
		var users []APIUser
		if err := json.Unmarshal(raw, &users); err != nil {
			return fmt.Errorf("read API user registry: %w", err)
		}
		for _, user := range users {
			a.users[user.ID] = user
		}
	} else {
		id := server.AdminUser
		if id == "" {
			id = "admin"
		}
		a.users[id] = APIUser{ID: id, Name: "Admin", Enabled: true, Scopes: append([]string(nil), allScopes...), CreatedAt: time.Now().UTC()}
		if err := a.saveUsersLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (a *adminAuth) saveKeysLocked() error {
	records := make([]apikey.KeyRecord, 0, len(a.keys))
	for _, rec := range a.keys {
		records = append(records, rec)
	}
	return apikey.SaveRegistry(a.registry, records)
}

func (a *adminAuth) saveUsersLocked() error {
	users := make([]APIUser, 0, len(a.users))
	for _, user := range a.users {
		users = append(users, user)
	}
	b, err := json.Marshal(users)
	if err != nil {
		return err
	}
	return a.registry.Set(apiUserRegistryKey, b, 0)
}

// validateAPIKey returns (authenticated, authorized). Authenticated but
// under-scoped / wrong-index / rate-limited requests are 403/429, not 401.
func (a *adminAuth) validateAPIKey(c fh.Ctx) (bool, bool) {
	key := strings.TrimSpace(c.Get("X-API-Key"))
	if key == "" {
		authorization := c.Get("Authorization")
		if len(authorization) >= 7 && strings.EqualFold(authorization[:7], "Bearer ") {
			key = strings.TrimSpace(authorization[7:])
		}
	}
	if key == "" {
		return false, false
	}
	id, _ := apikey.SplitKey(key)
	a.mu.RLock()
	rec, exists := a.keys[id]
	verified := exists && apikey.VerifyRecord(c, key, rec)
	if !verified {
		// Fall back to scanning only when the embedded ID does not resolve
		// (legacy bootstrap keys have no embedded ID).
		for _, candidate := range a.keys {
			if apikey.VerifyRecord(c, key, candidate) {
				rec, verified = candidate, true
				break
			}
		}
	}
	user := a.users[rec.SubjectID]
	a.mu.RUnlock()
	if !verified || rec.Revoked || !user.Enabled {
		return false, false
	}
	// Per-index / tenant scoping (alias resolved to concrete index first).
	if idx := indexIDFromPath(c.Path()); idx != "" && len(user.Indexes) > 0 {
		if a.server != nil && a.server.Manager != nil {
			idx = a.server.Manager.ResolveID(idx)
		}
		allowed := false
		for _, allowedID := range user.Indexes {
			if allowedID == "*" || allowedID == idx {
				allowed = true
				break
			}
		}
		if !allowed {
			return true, false
		}
	}
	if !hasRequiredScopes(rec.Scopes, []string{requiredScopeFor(c.Method(), c.Path())}) {
		return true, false
	}
	// Rate limit per key + IP.
	if !a.allowAPIRequest(rec.ID, c.IP()) {
		c.Locals("rate_limited", true)
		return true, false
	}
	a.touchKey(rec.ID)
	c.Locals("api_user", user.ID)
	c.Locals("api_tenant", user.Tenant)
	c.Locals("api_user_indexes", user.Indexes)
	return true, true
}

func hasRequiredScopes(have, need []string) bool {
	set := expandScopes(have)
	for _, value := range need {
		if !set[value] {
			return false
		}
	}
	return true
}

func (a *adminAuth) requireAdmin(c fh.Ctx, write bool) error {
	if a == nil || a.manager == nil {
		return fhError(c, 401, "admin authentication is not configured")
	}
	s := session.Get(c)
	user, _ := s.Get(adminSessionUserKey).(string)
	a.credentialMu.RLock()
	adminUsername := a.username
	a.credentialMu.RUnlock()
	if user == "" || user != adminUsername {
		return fhError(c, 401, "admin session required")
	}
	if !a.managerIsSafeForRequest(c) {
		return fhError(c, 403, "admin session requires HTTPS or loopback")
	}
	if write && !a.validCSRF(c, s) {
		return fhError(c, 403, "invalid CSRF token")
	}
	return nil
}

func (a *adminAuth) listAPIUsers(c fh.Ctx) error {
	if err := a.requireAdmin(c, false); err != nil {
		return err
	}
	a.mu.RLock()
	users := make([]APIUser, 0, len(a.users))
	for _, user := range a.users {
		users = append(users, user)
	}
	a.mu.RUnlock()
	return c.JSON(users)
}

func (a *adminAuth) createAPIUser(c fh.Ctx) error {
	if err := a.requireAdmin(c, true); err != nil {
		return err
	}
	var req createAPIUserRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, "invalid user request")
	}
	req.ID, req.Name = strings.TrimSpace(req.ID), strings.TrimSpace(req.Name)
	if !safeRegistryID.MatchString(req.ID) || req.Name == "" || len(req.Name) > 120 {
		return fhError(c, 400, "user id or name is invalid")
	}
	scopes, err := normalizeScopes(req.Scopes)
	if err != nil {
		return fhError(c, 400, err.Error())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.users[req.ID]; exists {
		return fhError(c, 409, "user already exists")
	}
	user := APIUser{ID: req.ID, Name: req.Name, Enabled: true, Scopes: scopes, Indexes: req.Indexes, Tenant: strings.TrimSpace(req.Tenant), CreatedAt: time.Now().UTC()}
	a.users[user.ID] = user
	if err := a.saveUsersLocked(); err != nil {
		delete(a.users, user.ID)
		return fhError(c, 500, "could not save API user")
	}
	a.audit("apiuser.create", actorOf(c), user.ID, "ok")
	return c.Status(201).JSON(user)
}

func (a *adminAuth) disableAPIUser(c fh.Ctx) error {
	if err := a.requireAdmin(c, true); err != nil {
		return err
	}
	id := strings.TrimSpace(c.Param("id"))
	a.mu.Lock()
	defer a.mu.Unlock()
	user, ok := a.users[id]
	if !ok {
		return fhError(c, 404, "user not found")
	}
	user.Enabled = false
	a.users[id] = user
	for keyID, rec := range a.keys {
		if rec.SubjectID == id {
			rec.Revoked = true
			a.keys[keyID] = rec
		}
	}
	if err := a.saveUsersLocked(); err != nil {
		return fhError(c, 500, "could not save API user")
	}
	if err := a.saveKeysLocked(); err != nil {
		return fhError(c, 500, "could not revoke user keys")
	}
	a.audit("apiuser.disable", actorOf(c), id, "ok")
	return c.Status(204).SendString("")
}

func (a *adminAuth) listAPIKeys(c fh.Ctx) error {
	if err := a.requireAdmin(c, false); err != nil {
		return err
	}
	a.mu.RLock()
	type keyView struct {
		apikey.KeyRecord
		LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	}
	records := make([]keyView, 0, len(a.keys))
	for _, rec := range a.keys {
		rec.Hash = ""
		view := keyView{KeyRecord: rec}
		if last, ok := a.keyLastUsed(rec.ID); ok {
			view.LastUsedAt = &last
		}
		records = append(records, view)
	}
	a.mu.RUnlock()
	return c.JSON(records)
}

func (a *adminAuth) createAPIKey(c fh.Ctx) error {
	if err := a.requireAdmin(c, true); err != nil {
		return err
	}
	var req createAPIKeyRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, "invalid API key request")
	}
	req.UserID, req.Name = strings.TrimSpace(req.UserID), strings.TrimSpace(req.Name)
	if req.Name == "" || len(req.Name) > 120 {
		return fhError(c, 400, "key name is required")
	}
	expires := time.Time{}
	if req.ExpiresAt != "" {
		var err error
		expires, err = time.Parse(time.RFC3339, req.ExpiresAt)
		if err != nil || !expires.After(time.Now()) {
			return fhError(c, 400, "expires_at must be a future RFC3339 timestamp")
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	user, ok := a.users[req.UserID]
	if !ok || !user.Enabled {
		return fhError(c, 400, "enabled user required")
	}
	key, id, hash, err := generateManagedAPIKey(a.keys)
	if err != nil {
		return fhError(c, 500, "could not generate API key")
	}
	allowedIPs := make([]string, 0, len(req.AllowedIPs))
	for _, raw := range req.AllowedIPs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if net.ParseIP(raw) == nil {
			if _, _, err := net.ParseCIDR(raw); err != nil {
				return fhError(c, 400, "allowed IP entries must be IP addresses or CIDRs")
			}
		}
		allowedIPs = append(allowedIPs, raw)
	}
	rec := apikey.KeyRecord{ID: id, Name: req.Name, Hash: hash, Prefix: id, TenantID: user.Tenant, SubjectID: user.ID, Scopes: append([]string(nil), user.Scopes...), ExpiresAt: expires, AllowedIPs: allowedIPs}
	a.keys[id] = rec
	if err := a.saveKeysLocked(); err != nil {
		delete(a.keys, id)
		return fhError(c, 500, "could not save API key")
	}
	a.audit("apikey.create", actorOf(c), id, "ok")
	return c.Status(201).JSON(map[string]any{"id": id, "name": req.Name, "user_id": user.ID, "key": key, "expires_at": expires})
}

func (a *adminAuth) rotateAPIKey(c fh.Ctx) error {
	if err := a.requireAdmin(c, true); err != nil {
		return err
	}
	id := strings.TrimSpace(c.Param("id"))
	a.mu.Lock()
	defer a.mu.Unlock()
	old, ok := a.keys[id]
	if !ok || old.Revoked {
		return fhError(c, 404, "active API key not found")
	}
	if !old.ExpiresAt.IsZero() && !old.ExpiresAt.After(time.Now()) {
		return fhError(c, 409, "expired API key cannot be rotated")
	}
	user, ok := a.users[old.SubjectID]
	if !ok || !user.Enabled {
		return fhError(c, 409, "API key owner is disabled")
	}
	key, newID, hash, err := generateManagedAPIKey(a.keys)
	if err != nil {
		return fhError(c, 500, "could not generate API key")
	}
	replacement := apikey.KeyRecord{
		ID: newID, Name: old.Name, Hash: hash, Prefix: newID,
		SubjectID: old.SubjectID, Scopes: append([]string(nil), old.Scopes...),
		ExpiresAt: old.ExpiresAt, AllowedIPs: append([]string(nil), old.AllowedIPs...),
	}
	old.Revoked = true
	a.keys[id] = old
	a.keys[newID] = replacement
	if err := a.saveKeysLocked(); err != nil {
		delete(a.keys, newID)
		old.Revoked = false
		a.keys[id] = old
		return fhError(c, 500, "could not save rotated API key")
	}
	a.audit("apikey.rotate", actorOf(c), id+"->"+newID, "ok")
	return c.Status(201).JSON(map[string]any{
		"id": newID, "name": replacement.Name, "user_id": replacement.SubjectID,
		"key": key, "expires_at": replacement.ExpiresAt, "rotated_from": id,
	})
}

func (a *adminAuth) revokeAPIKey(c fh.Ctx) error {
	if err := a.requireAdmin(c, true); err != nil {
		return err
	}
	id := strings.TrimSpace(c.Param("id"))
	a.mu.Lock()
	defer a.mu.Unlock()
	rec, ok := a.keys[id]
	if !ok {
		return fhError(c, 404, "API key not found")
	}
	rec.Revoked = true
	a.keys[id] = rec
	if err := a.saveKeysLocked(); err != nil {
		return fhError(c, 500, "could not revoke API key")
	}
	a.audit("apikey.revoke", actorOf(c), id, "ok")
	return c.Status(204).SendString("")
}

func randomRegistryID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func generateManagedAPIKey(existing map[string]apikey.KeyRecord) (key, id, hash string, err error) {
	for attempt := 0; attempt < 3; attempt++ {
		randomID, randomErr := randomRegistryID()
		if randomErr != nil {
			return "", "", "", randomErr
		}
		key, hash, err = apikey.Generate("lx_"+randomID, 32)
		if err != nil {
			return "", "", "", err
		}
		id, _ = apikey.SplitKey(key)
		if _, collision := existing[id]; !collision {
			return key, id, hash, nil
		}
	}
	return "", "", "", fmt.Errorf("could not allocate unique key ID")
}

func normalizeScopes(scopes []string) ([]string, error) {
	if len(scopes) == 0 {
		scopes = append([]string(nil), allScopes...)
	}
	allowed := map[string]bool{readScope: true, writeScope: true, ScopeSearchRead: true, ScopeDocsWrite: true, ScopeIndexAdmin: true, ScopeDatasourceAdmin: true}
	result := make([]string, 0, len(scopes))
	seen := make(map[string]bool)
	for _, scope := range scopes {
		scope = strings.TrimSpace(scope)
		if !allowed[scope] {
			return nil, errors.New("scopes may only include search:read, docs:write, index:admin, datasource:admin (legacy lookup:read/lookup:write also accepted)")
		}
		if !seen[scope] {
			seen[scope] = true
			result = append(result, scope)
		}
	}
	return result, nil
}
