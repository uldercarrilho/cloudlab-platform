// Package session provides session management for distributed systems
package session

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
)

const (
	// DefaultSessionExpiration is the default session expiration time
	DefaultSessionExpiration = 24 * time.Hour

	// DefaultSessionKeyLength is the default length of session keys
	DefaultSessionKeyLength = 32

	// SessionNamespace is the cache namespace for sessions
	SessionNamespace = "session"
)

// Session represents user session data
type Session struct {
	ID        string                 `json:"id"`
	UserID    string                 `json:"user_id"`
	Data      map[string]interface{} `json:"data"`
	CreatedAt time.Time              `json:"created_at"`
	UpdatedAt time.Time              `json:"updated_at"`
	ExpiresAt time.Time              `json:"expires_at"`
	IPAddress string                 `json:"ip_address"`
	UserAgent string                 `json:"user_agent"`
}

// Manager handles session operations
type Manager struct {
	cache      cache.Cache
	logger     *logrus.Logger
	expiration time.Duration
	keyLength  int
}

// NewManager creates a new session manager
func NewManager(cache cache.Cache, logger *logrus.Logger) *Manager {
	return &Manager{
		cache:      cache.WithNamespace(SessionNamespace),
		logger:     logger,
		expiration: DefaultSessionExpiration,
		keyLength:  DefaultSessionKeyLength,
	}
}

// WithExpiration sets custom session expiration
func (m *Manager) WithExpiration(expiration time.Duration) *Manager {
	m.expiration = expiration
	return m
}

// WithKeyLength sets custom session key length
func (m *Manager) WithKeyLength(keyLength int) *Manager {
	m.keyLength = keyLength
	return m
}

// Create creates a new session
func (m *Manager) Create(ctx context.Context, userID string, ipAddress string, userAgent string) (*Session, error) {
	sessionID, err := m.generateSessionID()
	if err != nil {
		return nil, fmt.Errorf("generate session ID: %w", err)
	}

	now := time.Now()
	session := &Session{
		ID:        sessionID,
		UserID:    userID,
		Data:      make(map[string]interface{}),
		CreatedAt: now,
		UpdatedAt: now,
		ExpiresAt: now.Add(m.expiration),
		IPAddress: ipAddress,
		UserAgent: userAgent,
	}

	if err := m.cache.Set(ctx, sessionID, session, m.expiration); err != nil {
		return nil, fmt.Errorf("store session: %w", err)
	}

	m.logger.WithFields(logrus.Fields{
		"session_id": sessionID,
		"user_id":    userID,
		"ip_address": ipAddress,
		"expires_at": session.ExpiresAt,
	}).Info("Session created")

	return session, nil
}

// Get retrieves a session by ID
func (m *Manager) Get(ctx context.Context, sessionID string) (*Session, error) {
	var session Session
	if err := m.cache.Get(ctx, sessionID, &session); err != nil {
		return nil, fmt.Errorf("get session: %w", err)
	}

	// Check if session is expired
	if time.Now().After(session.ExpiresAt) {
		// Clean up expired session
		_ = m.Delete(ctx, sessionID)
		return nil, fmt.Errorf("session expired")
	}

	return &session, nil
}

// Update updates session data
func (m *Manager) Update(ctx context.Context, sessionID string, data map[string]interface{}) error {
	session, err := m.Get(ctx, sessionID)
	if err != nil {
		return fmt.Errorf("get session for update: %w", err)
	}

	// Update session data
	for key, value := range data {
		session.Data[key] = value
	}
	session.UpdatedAt = time.Now()

	// Store updated session with remaining TTL
	ttl, err := m.cache.TTL(ctx, sessionID)
	if err != nil {
		ttl = m.expiration // Fallback to default expiration
	}

	if err := m.cache.Set(ctx, sessionID, session, ttl); err != nil {
		return fmt.Errorf("update session: %w", err)
	}

	m.logger.WithFields(logrus.Fields{
		"session_id": sessionID,
		"user_id":    session.UserID,
		"updated_at": session.UpdatedAt,
	}).Debug("Session updated")

	return nil
}

// Refresh extends session expiration
func (m *Manager) Refresh(ctx context.Context, sessionID string) error {
	session, err := m.Get(ctx, sessionID)
	if err != nil {
		return fmt.Errorf("get session for refresh: %w", err)
	}

	// Extend expiration
	session.ExpiresAt = time.Now().Add(m.expiration)
	session.UpdatedAt = time.Now()

	if err := m.cache.Set(ctx, sessionID, session, m.expiration); err != nil {
		return fmt.Errorf("refresh session: %w", err)
	}

	m.logger.WithFields(logrus.Fields{
		"session_id": sessionID,
		"user_id":    session.UserID,
		"expires_at": session.ExpiresAt,
	}).Debug("Session refreshed")

	return nil
}

// Delete removes a session
func (m *Manager) Delete(ctx context.Context, sessionID string) error {
	// Get session info for logging before deletion
	session, err := m.Get(ctx, sessionID)
	logFields := logrus.Fields{"session_id": sessionID}
	if err == nil {
		logFields["user_id"] = session.UserID
	}

	if err := m.cache.Delete(ctx, sessionID); err != nil {
		return fmt.Errorf("delete session: %w", err)
	}

	m.logger.WithFields(logFields).Info("Session deleted")
	return nil
}

// DeleteAllForUser removes all sessions for a specific user
func (m *Manager) DeleteAllForUser(ctx context.Context, userID string) error {
	// This is a simplified implementation. In production, you might want to:
	// 1. Keep a separate index of user sessions
	// 2. Use Redis SET to track user sessions
	// 3. Use Redis SCAN to find sessions more efficiently

	pattern := "*"
	keys, err := m.cache.Keys(ctx, pattern)
	if err != nil {
		return fmt.Errorf("get session keys: %w", err)
	}

	keysToDelete := make([]string, 0)
	for _, key := range keys {
		var session Session
		if err := m.cache.Get(ctx, key, &session); err != nil {
			continue // Skip invalid sessions
		}

		if session.UserID == userID {
			keysToDelete = append(keysToDelete, key)
		}
	}

	if len(keysToDelete) > 0 {
		if err := m.cache.Delete(ctx, keysToDelete...); err != nil {
			return fmt.Errorf("delete user sessions: %w", err)
		}

		m.logger.WithFields(logrus.Fields{
			"user_id":        userID,
			"sessions_count": len(keysToDelete),
		}).Info("All user sessions deleted")
	}

	return nil
}

// Count returns the approximate number of active sessions
func (m *Manager) Count(ctx context.Context) (int64, error) {
	keys, err := m.cache.Keys(ctx, "*")
	if err != nil {
		return 0, fmt.Errorf("get session keys: %w", err)
	}

	return int64(len(keys)), nil
}

// CleanupExpired removes expired sessions (this should be called periodically)
func (m *Manager) CleanupExpired(ctx context.Context) (int64, error) {
	keys, err := m.cache.Keys(ctx, "*")
	if err != nil {
		return 0, fmt.Errorf("get session keys: %w", err)
	}

	expiredKeys := make([]string, 0)
	for _, key := range keys {
		var session Session
		if err := m.cache.Get(ctx, key, &session); err != nil {
			// Session might be corrupted or already expired
			expiredKeys = append(expiredKeys, key)
			continue
		}

		if time.Now().After(session.ExpiresAt) {
			expiredKeys = append(expiredKeys, key)
		}
	}

	if len(expiredKeys) > 0 {
		if err := m.cache.Delete(ctx, expiredKeys...); err != nil {
			return 0, fmt.Errorf("delete expired sessions: %w", err)
		}

		m.logger.WithField("expired_count", len(expiredKeys)).Info("Cleaned up expired sessions")
	}

	return int64(len(expiredKeys)), nil
}

// GetStats returns session statistics
func (m *Manager) GetStats(ctx context.Context) map[string]interface{} {
	stats := map[string]interface{}{
		"expiration": m.expiration.String(),
		"key_length": m.keyLength,
		"namespace":  SessionNamespace,
	}

	// Get total session count
	if count, err := m.Count(ctx); err == nil {
		stats["total_sessions"] = count
	} else {
		stats["total_sessions"] = "unavailable"
	}

	// Include cache stats
	cacheStats := m.cache.Stats()
	stats["cache"] = cacheStats

	return stats
}

// generateSessionID generates a cryptographically secure session ID
func (m *Manager) generateSessionID() (string, error) {
	bytes := make([]byte, m.keyLength)
	if _, err := rand.Read(bytes); err != nil {
		return "", fmt.Errorf("generate random bytes: %w", err)
	}

	return hex.EncodeToString(bytes), nil
}

// SessionMiddleware provides HTTP middleware for session management
type SessionMiddleware struct {
	manager    *Manager
	logger     *logrus.Logger
	cookieName string
	domain     string
	path       string
	secure     bool
	httpOnly   bool
	sameSite   string
}

// NewSessionMiddleware creates new session middleware
func NewSessionMiddleware(manager *Manager, logger *logrus.Logger) *SessionMiddleware {
	return &SessionMiddleware{
		manager:    manager,
		logger:     logger,
		cookieName: "session_id",
		domain:     "",
		path:       "/",
		secure:     false, // Set to true in production with HTTPS
		httpOnly:   true,
		sameSite:   "Lax",
	}
}

// WithCookieSettings configures cookie settings for sessions
func (m *SessionMiddleware) WithCookieSettings(name, domain, path, sameSite string, secure, httpOnly bool) *SessionMiddleware {
	m.cookieName = name
	m.domain = domain
	m.path = path
	m.secure = secure
	m.httpOnly = httpOnly
	m.sameSite = sameSite
	return m
}

// GetSessionID extracts session ID from request
func (m *SessionMiddleware) GetSessionID(cookieValue string) string {
	return cookieValue
}

// CreateSessionCookie creates a session cookie value
func (m *SessionMiddleware) CreateSessionCookie(sessionID string) map[string]interface{} {
	return map[string]interface{}{
		"name":      m.cookieName,
		"value":     sessionID,
		"path":      m.path,
		"domain":    m.domain,
		"secure":    m.secure,
		"http_only": m.httpOnly,
		"same_site": m.sameSite,
		"expires":   time.Now().Add(m.manager.expiration),
	}
}

// DeleteSessionCookie creates a cookie value to delete the session
func (m *SessionMiddleware) DeleteSessionCookie() map[string]interface{} {
	return map[string]interface{}{
		"name":      m.cookieName,
		"value":     "",
		"path":      m.path,
		"domain":    m.domain,
		"secure":    m.secure,
		"http_only": m.httpOnly,
		"same_site": m.sameSite,
		"expires":   time.Now().Add(-time.Hour), // Expire in the past
	}
}
