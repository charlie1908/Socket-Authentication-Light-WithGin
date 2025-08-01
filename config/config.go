package config

//go get github.com/spf13/viper

import (
	"fmt"
	"github.com/spf13/viper"
	"strconv"
	"strings"
	"time"
)

type Byte []byte

func (b Byte) byteAppendComma(text string) []byte {
	for _, num := range strings.Split(text, ",") {
		intNum, _ := strconv.Atoi(strings.TrimSpace(num))
		b = append(b, byte(intNum))
	}
	return b
}

func getConfigPrm(root string, prm string) interface{} {
	viper.SetConfigName("config")
	viper.AddConfigPath("./config")
	viper.AutomaticEnv()
	if err := viper.ReadInConfig(); err != nil {
		fmt.Printf("Error reading config file, %s", err)
	}

	// 🔧 Kök seviyedeki key'ler için özel durum
	if root == "" {
		return viper.Get(prm)
	}
	return viper.Get(root + "." + prm)
}

type configuration struct {
	SECRETKEY              string
	REDISPASSWORD          string
	TOKENEXPIRETIME        time.Duration
	REFRESHTOKENEXPIRETIME time.Duration
	REDISURL               string
	BYTES                  []byte
	GAMEID                 string
}

var byteStrings = getConfigPrm("encryption", "bytes").(string)
var bytes = make(Byte, 0).byteAppendComma(byteStrings)
var Config = configuration{
	SECRETKEY:              "2909012565820034",
	REDISPASSWORD:          getConfigPrm("redis", "password").(string),
	REDISURL:               getConfigPrm("redis", "url").(string),
	TOKENEXPIRETIME:        time.Minute * time.Duration(getConfigPrm("redis", "tokenExpireTime").(int)),
	REFRESHTOKENEXPIRETIME: time.Minute * time.Duration(getConfigPrm("redis", "refreshTokenExpireTime").(int)),
	BYTES:                  bytes,
	GAMEID:                 getConfigPrm("", "gameId").(string),
}
