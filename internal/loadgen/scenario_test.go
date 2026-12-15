package loadgen

import (
	"math/rand"
	"testing"
	"time"

	"shardpilot/internal/shardmap"
)

func TestUniformSpreadsKeys(t *testing.T) {
	sc, err := NewScenario("uniform", 10000)
	if err != nil {
		t.Fatal(err)
	}
	counts := share(sc, 8000)
	for shard, n := range counts {
		if n > 800 {
			t.Fatalf("shard %d got %d of 8000 keys", shard, n)
		}
	}
}

func TestHotStaticStaysOnOneShard(t *testing.T) {
	sc, err := NewScenario("hot-static", 10000)
	if err != nil {
		t.Fatal(err)
	}
	counts := share(sc, 5000)
	var hotShard shardmap.ShardID
	hot := 0
	for shard, n := range counts {
		if n > hot {
			hot = n
			hotShard = shard
		}
	}
	if hot < 4000 {
		t.Fatalf("hottest shard %d got %d of 5000, want at least 4000", hotShard, hot)
	}
	if hotShard != 7 {
		t.Fatalf("hot shard = %d, want 7", hotShard)
	}
}

func TestLaterScenariosAreNotReady(t *testing.T) {
	for _, name := range []string{"hot-periodic", "hot-sudden"} {
		if _, err := NewScenario(name, 10); err == nil {
			t.Fatalf("%s unexpectedly implemented", name)
		}
	}
}

func share(sc Scenario, n int) map[shardmap.ShardID]int {
	r := rand.New(rand.NewSource(1))
	counts := map[shardmap.ShardID]int{}
	for i := 0; i < n; i++ {
		counts[shardmap.ShardOf(sc.Key(time.Duration(i), r))]++
	}
	return counts
}
