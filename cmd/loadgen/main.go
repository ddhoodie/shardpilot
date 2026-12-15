package main

import (
	"context"
	"flag"
	"log"
	"time"

	"shardpilot/internal/client"
	"shardpilot/internal/loadgen"
)

func main() {
	coord := flag.String("coordinator", "http://localhost:8000", "coordinator address")
	scenario := flag.String("scenario", "uniform", "uniform | hot-static | hot-periodic | hot-sudden")
	keys := flag.Int("keys", 100000, "size of the key space")
	rate := flag.Int("rate", 2000, "requests per second")
	duration := flag.Duration("duration", 5*time.Minute, "experiment length")
	writeRatio := flag.Float64("write-ratio", 0.2, "fraction of requests that are writes")
	out := flag.String("out", "results/run.csv", "CSV output path")
	flag.Parse()

	sc, err := loadgen.NewScenario(*scenario, *keys)
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	c := client.New(*coord)
	if err := c.Refresh(ctx); err != nil {
		log.Fatal(err)
	}
	err = loadgen.Run(ctx, c, loadgen.Config{
		Rate:       *rate,
		Duration:   *duration,
		WriteRatio: *writeRatio,
		Scenario:   sc,
		OutPath:    *out,
	})
	if err != nil {
		log.Fatal(err)
	}
}
