package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"netprobe/internal/app"
	"netprobe/internal/config"
	native "netprobe/internal/storage/clickhouse"
)

var version = "dev"

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, out, errOut io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(errOut, "usage: netprobe <run | check | migrate> --config PATH; netprobe version")
		return 2
	}
	switch args[0] {
	case "version":
		if len(args) != 1 {
			fmt.Fprintln(errOut, "version accepts no arguments")
			return 2
		}
		fmt.Fprintln(out, "netprobe", version)
		return 0
	case "check", "migrate", "run":
		flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
		// Flag parsing can echo user-supplied values; keep errors bounded and private.
		flags.SetOutput(io.Discard)
		path := flags.String("config", "config.yaml", "configuration path")
		if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 {
			fmt.Fprintf(errOut, "usage: netprobe %s --config PATH\n", args[0])
			return 2
		}
		c, err := config.Load(*path)
		if err != nil {
			fmt.Fprintln(errOut, "configuration invalid:", err)
			return 1
		}
		switch args[0] {
		case "check":
			fmt.Fprintf(out, "configuration valid: %d targets\n", len(c.Targets))
			return 0
		case "migrate":
			sql, err := native.MigrationSQL(c.ClickHouse.Database)
			if err != nil {
				fmt.Fprintln(errOut, err)
				return 1
			}
			fmt.Fprintf(out, "CREATE DATABASE IF NOT EXISTS `%s`;\n%s;\n", c.ClickHouse.Database, sql)
			return 0
		default:
			return runDaemon(c, out, errOut)
		}
	default:
		fmt.Fprintln(errOut, "unknown command; available commands: run, check, migrate, version")
		return 2
	}
}

func runDaemon(cfg *config.Config, out, errOut io.Writer) int {
	level := slog.LevelInfo
	switch cfg.Logging.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	options := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if cfg.Logging.Format == "text" {
		handler = slog.NewTextHandler(out, options)
	} else {
		handler = slog.NewJSONHandler(out, options)
	}
	logger := slog.New(handler)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() { _, err := app.Run(ctx, cfg, logger); done <- err }()
	report := func(err error) int {
		if err != nil {
			logger.Error("probe service stopped with error", "error", err)
			return 1
		}
		return 0
	}
	select {
	case err := <-done:
		return report(err)
	case <-ctx.Done():
		stop() // A second interrupt restores the process default behavior.
		// This outer watchdog also bounds a startup/recovery filesystem syscall
		// blocked before app.Run could begin its own drain timer.
		timer := time.NewTimer(time.Duration(cfg.Runtime.ShutdownTimeout))
		defer timer.Stop()
		select {
		case err := <-done:
			return report(err)
		case <-timer.C:
			fmt.Fprintln(errOut, "shutdown deadline exceeded; in-memory observations are unconfirmed; inspect the durable spool")
			return 1
		}
	}
}
