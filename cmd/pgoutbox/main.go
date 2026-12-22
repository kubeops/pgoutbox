/*
Copyright AppsCode Inc. and Contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"runtime/debug"
	"slices"
	"time"

	"kubeops.dev/pgoutbox/apis"
	"kubeops.dev/pgoutbox/internal/listener"
	"kubeops.dev/pgoutbox/internal/listener/transaction"
	"kubeops.dev/pgoutbox/internal/telemetry"
	"kubeops.dev/pgoutbox/internal/telemetry/metrics"
	"kubeops.dev/pgoutbox/internal/util"

	"github.com/jackc/pgx/v5"
	"github.com/urfave/cli/v2"
)

const missingTablesPollInterval = time.Minute

var errMissingTableCreated = errors.New("a missing filter table was created")

// GetVersion returns latest git hash of commit.
func GetVersion() string {
	version := "unknown"

	info, ok := debug.ReadBuildInfo()
	if ok {
		for _, item := range info.Settings {
			if item.Key == "vcs.revision" && len(item.Value) > 4 {
				version = item.Value[:4]
			}
		}
	}

	return version
}

func main() {
	cli.VersionFlag = &cli.BoolFlag{
		Name:    "version",
		Aliases: []string{"v"},
		Usage:   "print only the version",
	}

	version := GetVersion()

	app := &cli.App{
		Name:    "PgOutbox",
		Usage:   "listen PostgreSQL events",
		Version: version,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "config",
				Value:   "config.yml",
				Aliases: []string{"c"},
				Usage:   "path to config file",
			},
		},
		Action: func(c *cli.Context) error {
			ctx, cancel := util.SetupSignalContext()
			defer cancel()

			cfg, err := apis.InitConfig(c.String("config"))
			if err != nil {
				return fmt.Errorf("get config: %w", err)
			}

			if err = cfg.Validate(); err != nil {
				return fmt.Errorf("validate config: %w", err)
			}

			logger := apis.InitSlog(cfg.Logger, version, false)

			if cfg.Telemetry == nil || cfg.Telemetry.Enabled {
				if err = telemetry.InitMetrics(ctx, version); err != nil {
					return fmt.Errorf("initialize telemetry: %w", err)
				}
			}

			pgxConn, pgConn, err := initPgxConnections(ctx, cfg.Database, logger, time.Minute*10)
			if err != nil {
				return fmt.Errorf("pgx connection: %w", err)
			}

			tables, missingTables, err := splitTablesByExistence(ctx, pgxConn, slices.Sorted(maps.Keys(cfg.Listener.Filter.Tables)))
			if err != nil {
				return fmt.Errorf("check filter tables: %w", err)
			}

			ctx, cancelCause := context.WithCancelCause(ctx)
			defer cancelCause(nil)

			if len(missingTables) > 0 {
				logger.Warn("filter tables do not exist, skipping them until they are created",
					slog.Any("missing", missingTables))

				watchConn, err := pgx.ConnectConfig(ctx, pgxConn.Config())
				if err != nil {
					return fmt.Errorf("missing tables watch connection: %w", err)
				}

				go watchMissingTables(ctx, cancelCause, watchConn, missingTables, logger)
			}

			if err = configureReplicaIdentityToFull(ctx, pgxConn, tables); err != nil {
				return fmt.Errorf("configure replica identity: %w", err)
			}
			pub, err := factoryPublisher(ctx, cfg.Publisher, logger)
			if err != nil {
				return fmt.Errorf("factory publisher: %w", err)
			}

			defer func() {
				if err := pub.Close(); err != nil {
					slog.Error("close publisher failed", "err", err.Error())
				}
			}()

			metricsCollector, err := metrics.New()
			if err != nil {
				return fmt.Errorf("initialize metrics: %w", err)
			}

			svc := listener.NewWalListener(
				cfg,
				tables,
				logger,
				listener.NewRepository(pgxConn),
				newReplicationConn(pgConn),
				pub,
				transaction.NewParser(logger),
				metricsCollector,
			)

			go svc.InitHandlers(ctx)

			if err = svc.Process(ctx); err != nil {
				return fmt.Errorf("service process: %w", err)
			}

			if cause := context.Cause(ctx); errors.Is(cause, errMissingTableCreated) {
				return cause
			}

			return nil
		},
	}

	// A lost connection ends Process, so exit non-zero to let the restart
	// rediscover the primary instead of looking like a clean shutdown.
	if err := app.Run(os.Args); err != nil {
		slog.Error("service error", "err", err)
		os.Exit(1)
	}
}
