package redis_test

import (
	"context"
	"github.com/qmaru/qdb/cache/redis"
	"testing"
)

func TestRedis(t *testing.T) {
	ctx := context.Background()
	rdb := redis.NewDefault(ctx, "127.0.0.1:6379", "", 0)
	err := rdb.Ping()
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close()

	key := "qdb:1"

	err = rdb.SetJSON(key, map[string]string{"name": "qmaru"}, 0)
	if err != nil {
		t.Fatal(err)
	}

	var result map[string]string
	err = rdb.GetJSON(key, &result)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("redis get key:%s value:%v\n", key, result)
}
