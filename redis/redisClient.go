package redis

//go get github.com/go-redis/redis/v9
//go get github.com/ulule/limiter/v3
//go get github.com/ulule/limiter/v3/drivers/store/redis

import (
	"context"
	"encoding/json"
	"github.com/redis/go-redis/v9"
	"github.com/ulule/limiter/v3"
	redisStore "github.com/ulule/limiter/v3/drivers/store/redis"
	config "goSocket/config"
	"log"
	"time"
)

type RedisClient struct {
	c *redis.Client
}

var client = &RedisClient{}
var ctx = context.Background()

func GetRedisClient() *RedisClient {

	//Test Redis
	//redisPass, _ := config.Decrypt(config.Config.REDISPASSWORD, config.Config.SECRETKEY)
	//redisUrlPrm, _ := config.Decrypt(config.Config.REDISURL, config.Config.SECRETKEY)
	//fmt.Println(redisPass)
	//fmt.Println(redisUrlPrm)

	redisPassword, _ := config.Decrypt(config.Config.REDISPASSWORD, config.Config.SECRETKEY)
	redisUrl, _ := config.Decrypt(config.Config.REDISURL, config.Config.SECRETKEY)
	rdb := redis.NewClient(&redis.Options{
		Addr:     redisUrl,
		Password: redisPassword, // no password set
		DB:       0,             // use default DB
	})

	if err := rdb.Ping(ctx).Err(); err != nil {
		panic("Unable to connect to redis " + err.Error())
	}
	client.c = rdb
	return client
}

func (client *RedisClient) SetKey(key string, value interface{}, expiration time.Duration) error {
	cacheData, err := json.Marshal(value)
	if err != nil {
		return err
	}

	err = client.c.Set(ctx, key, cacheData, expiration).Err()
	if err != nil {
		return err
	}
	return nil
}

func (client *RedisClient) GetKey(key string, src interface{}) error {
	val, err := client.c.Get(ctx, key).Result()
	if err == redis.Nil || err != nil {
		return err
	}

	err = json.Unmarshal([]byte(val), &src)
	if err != nil {
		return err
	}
	return nil
}

func (client *RedisClient) DeleteKey(key string) error {
	err := client.c.Del(ctx, key).Err()
	if err != nil {
		return err
	}
	return nil
}

func (client *RedisClient) GetLifeTimeMinutes(key string) (int64, error) {
	ttl, err := client.c.TTL(ctx, key).Result()
	if err != nil {
		return 0, err
	}
	if ttl <= 0 {
		return 0, nil // Key yoksa ya da süresizse 0 döndür
	}
	return int64(ttl.Minutes()), nil
}

func GenerateRedisKey(userName string, gameId string, isRefreshToken bool) string {
	if isRefreshToken {
		return userName + ":" + gameId + ":RefreshToken"
	}
	return userName + ":" + gameId + ":Token"
}

func GetGlobalLimiter() *limiter.Limiter {
	var client = GetRedisClient()
	rate, err := limiter.NewRateFromFormatted("100-M") // Dakikada 100 istek
	//rate, err := limiter.NewRateFromFormatted("10-S") //Saniyede 10 istek
	if err != nil {
		log.Fatal(err)
	}

	store, err := redisStore.NewStoreWithOptions(client.c, limiter.StoreOptions{
		Prefix:   "rate_limiter",
		MaxRetry: 3,
	})
	if err != nil {
		log.Fatal(err)
	}

	globalLimiter := limiter.New(store, rate)
	return globalLimiter
}
