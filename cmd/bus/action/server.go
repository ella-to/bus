package action

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/urfave/cli/v3"

	"ella.to/bus"
)

const logo = `
██████╗░██╗░░░██╗░██████╗
██╔══██╗██║░░░██║██╔════╝
██████╦╝██║░░░██║╚█████╗░
██╔══██╗██║░░░██║░╚═══██╗
██████╦╝╚██████╔╝██████╔╝
╚═════╝░░╚═════╝░╚═════╝░ %s, %s

`

func ServerCommand() *cli.Command {
	return &cli.Command{
		Name:  "server",
		Usage: "starting the bus server",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "addr",
				Usage: "address to listen on",
				Value: "0.0.0.0:2021",
			},
			&cli.StringFlag{
				Name:  "path",
				Usage: "dir path to events log files",
				Value: "./bus_data",
			},
			&cli.StringFlag{
				Name:  "namespaces",
				Usage: "list of namespaces separated by comma",
			},
			&cli.StringFlag{
				Name:  "secret-key",
				Usage: `secret key used to encrypt the events log files`,
				Value: "",
			},
			&cli.IntFlag{
				Name:  "block-size",
				Usage: `block size used to encrypt the events log files`,
				Value: 4 * 1024,
			},
			&cli.IntFlag{
				Name:  "dup-size",
				Usage: `size of the duplicate checker cache (0 to disable)`,
				Value: 1000,
			},
			&cli.DurationFlag{
				Name:  "dup-ttl",
				Usage: `TTL for duplicate checker cache items (0 for no TTL)`,
				Value: 0,
			},
			&cli.BoolFlag{
				Name:  "sync",
				Usage: `fsync the events log before acknowledging a publish (durable across power loss, slower)`,
			},
			&cli.IntFlag{
				Name:  "max-body-size",
				Usage: `largest accepted publish request body in bytes`,
				Value: bus.DefaultMaxBodySize,
			},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			logLevel := getLogLevel(getValue(os.Getenv("BUS_LOG_LEVEL"), "INFO"))
			addr := getValue(os.Getenv("BUS_ADDR"), cmd.String("addr"))
			path := getValue(os.Getenv("BUS_PATH"), cmd.String("path"))
			namespaces := getSliceValues(os.Getenv("BUS_NAMESPACES"), cmd.String("namespaces"), ",")
			secretKey := getValue(os.Getenv("BUS_SECRET_KEY"), cmd.String("secret-key"))
			blockSize := getIntValue(os.Getenv("BUS_BLOCK_SIZE"), cmd.Int("block-size"))
			dupCacheSize := getIntValue(os.Getenv("BUS_DUP_SIZE"), cmd.Int("dup-size"))
			dupCacheTTL := getDurationValue(os.Getenv("BUS_DUP_TTL"), cmd.Duration("dup-ttl"))
			syncOnSave := getBoolValue(os.Getenv("BUS_SYNC"), cmd.Bool("sync"))
			maxBodySize := getIntValue(os.Getenv("BUS_MAX_BODY_SIZE"), cmd.Int("max-body-size"))

			if len(namespaces) == 0 {
				return errors.New("no namespaces provided")
			}

			slog.SetLogLoggerLevel(logLevel)

			if len(namespaces) == 0 {
				return fmt.Errorf("no namespaces provided")
			}

			if err := os.MkdirAll(path, os.ModePerm); err != nil {
				return err
			}

			var dupChecker bus.DuplicateChecker
			if dupCacheSize > 0 {
				dupChecker = bus.DefaultDuplicateChecker(dupCacheSize, dupCacheTTL)
			}

			handler, err := bus.CreateHandler(path, namespaces, secretKey, blockSize, dupChecker,
				bus.WithSyncOnSave(syncOnSave),
				bus.WithMaxBodySize(int64(maxBodySize)),
			)
			if err != nil {
				return err
			}

			server := &http.Server{
				Addr:    addr,
				Handler: handler,
			}

			// Channel to listen for interrupt signals
			stop := make(chan os.Signal, 1)
			signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

			// Goroutine to start the server
			listenErr := make(chan error, 1)
			go func() {
				fmt.Printf(logo, bus.Version, bus.GitCommit)
				slog.InfoContext(ctx, "server started", "address", addr, "namespaces", namespaces, "events_log_file", path, "log_level", logLevel.String(), "sync", syncOnSave)

				if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
					listenErr <- err
				}
			}()

			// Wait for an interrupt signal (Ctrl+C) or a failure to listen
			select {
			case <-stop:
			case err := <-listenErr:
				_ = handler.Close()
				return fmt.Errorf("failed to start server: %w", err)
			}
			slog.InfoContext(ctx, "Shutting down server...")

			// closes all the streams and causes all connected clients to disconnect
			if err = handler.Close(); err != nil {
				slog.ErrorContext(ctx, "failed to close handler", "error", err)
			}

			// Create a context with a timeout for the shutdown
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()

			// Attempt graceful shutdown
			return server.Shutdown(ctx)
		},
	}
}

func getSliceValues(a string, b string, split string) []string {
	if a == "" {
		a = b
	}

	if a == "" {
		return []string{}
	}

	results := strings.Split(a, split)

	// Trim spaces and remove empty strings
	var filtered []string
	for _, item := range results {
		trimmed := strings.TrimSpace(item)
		if trimmed != "" {
			filtered = append(filtered, trimmed)
		}
	}

	return filtered
}

func getValue(seq ...string) string {
	for _, s := range seq {
		if s != "" {
			return s
		}
	}
	return ""
}

func getIntValue(value string, defaultValue int) int {
	if value == "" {
		return defaultValue
	}

	v, err := strconv.Atoi(value)
	if err != nil {
		slog.Warn("ignoring invalid integer value", "value", value, "default", defaultValue)
		return defaultValue
	}

	return v
}

func getBoolValue(value string, defaultValue bool) bool {
	if value == "" {
		return defaultValue
	}

	v, err := strconv.ParseBool(value)
	if err != nil {
		slog.Warn("ignoring invalid boolean value", "value", value, "default", defaultValue)
		return defaultValue
	}

	return v
}

func getDurationValue(value string, defaultValue time.Duration) time.Duration {
	if value == "" {
		return defaultValue
	}

	v, err := time.ParseDuration(value)
	if err != nil {
		return defaultValue
	}

	return v
}

func getLogLevel(value string) slog.Level {
	switch strings.ToUpper(value) {
	case "DEBUG":
		return slog.LevelDebug
	case "INFO":
		return slog.LevelInfo
	case "WARN":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
