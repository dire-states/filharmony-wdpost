// Command filharmony-wdpost proves the miner's Window PoSt deadlines and
// declares faulty sectors recovered. It serves control protocol v1.
//
//	filharmony-wdpost [-config wdpost.toml]
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/dire-states/filharmony-common/config"
	"github.com/dire-states/filharmony-wdpost/internal/wdpost"
)

func main() {
	configPath := flag.String("config", "", "path to the config file (default wdpost.toml next to the executable, in its parent dir, or in ../run)")
	flag.Parse()
	log.SetOutput(os.Stderr)
	log.SetPrefix("wdpost: ")

	path := *configPath
	if path == "" {
		p, err := config.DefaultPath("wdpost.toml")
		if err != nil {
			log.Fatal(err)
		}
		path = p
	}
	cfg, err := wdpost.LoadConfig(path)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := wdpost.Run(ctx, cfg); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
