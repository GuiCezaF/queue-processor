package httpserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

// Server owns the HTTP listener lifecycle without making process decisions.
type Server struct {
	server *http.Server

	mu       sync.Mutex
	stopping bool
	listener net.Listener

	shutdownOnce sync.Once
	shutdownErr  error
}

func New(addr string) *Server {
	router := chi.NewRouter()
	router.Use(middleware.Logger)
	router.Use(middleware.Timeout(60 * time.Second))
	router.Use(middleware.RequestID)
	router.Use(middleware.ClientIPFromRemoteAddr)
	router.Use(middleware.Recoverer)

	registerRoutes(router)

	return &Server{server: &http.Server{
		Addr:           addr,
		Handler:        router,
		MaxHeaderBytes: 1 << 20,
	}}
}

func (s *Server) Run(ctx context.Context) error {
	if s == nil {
		return errors.New("HTTP server is required")
	}
	if ctx == nil {
		return errors.New("HTTP server context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Opening the listener and marking it active are atomic with respect to
	// Shutdown, so an early shutdown can never be followed by a late startup.
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return nil
	}
	listener, err := net.Listen("tcp", s.server.Addr)
	if err == nil {
		s.listener = listener
	}
	s.mu.Unlock()
	if err != nil {
		return fmt.Errorf("run HTTP server: listen: %w", err)
	}

	err = s.server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("run HTTP server: %w", err)
	}
	return errors.New("HTTP server stopped unexpectedly")
}

// Shutdown is idempotent and every call returns the first shutdown result.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.shutdownOnce.Do(func() {
		if ctx == nil {
			s.shutdownErr = errors.New("HTTP shutdown context is required")
			return
		}

		s.mu.Lock()
		s.stopping = true
		started := s.listener != nil
		s.mu.Unlock()
		if !started {
			return
		}
		if err := s.server.Shutdown(ctx); err != nil {
			shutdownErr := fmt.Errorf("shutdown HTTP server: %w", err)
			closeErr := s.server.Close()
			if closeErr != nil {
				closeErr = fmt.Errorf("force close HTTP server: %w", closeErr)
			}
			s.shutdownErr = errors.Join(shutdownErr, closeErr)
		}
	})
	return s.shutdownErr
}
