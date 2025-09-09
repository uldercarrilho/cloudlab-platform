package middleware

import (
	"time"

	"github.com/gin-gonic/gin"
	log "github.com/sirupsen/logrus"
)

// Logger provides structured request logging with latency, status, and request ID.
func Logger() gin.HandlerFunc {
	return func(c *gin.Context) {
		startTime := time.Now()

		c.Next()

		latency := time.Since(startTime)
		statusCode := c.Writer.Status()
		bytesWritten := c.Writer.Size()
		clientIP := c.ClientIP()
		userAgent := c.Request.UserAgent()
		method := c.Request.Method
		path := c.Request.URL.Path
		requestID := GetRequestID(c)

		entry := log.WithFields(log.Fields{
			"request_id":    requestID,
			"status_code":   statusCode,
			"latency_ms":    float64(latency.Microseconds()) / 1000.0,
			"bytes_written": bytesWritten,
			"client_ip":     clientIP,
			"method":        method,
			"path":          path,
			"user_agent":    userAgent,
		})

		if len(c.Errors) > 0 {
			entry.WithField("errors", c.Errors.String()).Error("request completed with errors")
			return
		}

		if statusCode >= 500 {
			entry.Error("request completed")
		} else if statusCode >= 400 {
			entry.Warn("request completed")
		} else {
			entry.Info("request completed")
		}
	}
}
