package authorization

import (
	"goSocket/config"
	"goSocket/redis"
	"strings"
	"time"
)

func ValidateToken(tok string, userName string, gameId string, refreshToken string) (result bool, Token string, RefreshToken string) {
	redisClient := redis.GetRedisClient()
	var redisToken = new(string)
	var err = redisClient.GetKey(redis.GenerateRedisKey(userName, gameId, false), redisToken)
	if err != nil {
		return false, "", ""
	}
	if *redisToken == tok { //Gelen Token dogru ise
		var lifeTime, errLifetime = redisClient.GetLifeTimeMinutes(redis.GenerateRedisKey(userName, gameId, false)) //Expire suresi alinir.
		if errLifetime != nil {
			return false, "", ""
		}
		//Token Expire suresine 15 dakka kalmis ise degistirilir..
		if lifeTime <= 15 { //1. Kontrol
			usermutex := config.GetUserMutex(userName) //go get github.com/patrickmn/go-cache
			usermutex.Lock()                           //Kullanici bazli Lock
			defer usermutex.Unlock()
			//2.Kere Kontrol
			var lifeTime, errLifetime = redisClient.GetLifeTimeMinutes(redis.GenerateRedisKey(userName, gameId, false)) //2.kere Expire suresi alinir.
			if errLifetime != nil {
				return true, "", ""
			}
			if lifeTime <= 15 { //2.Kontrol
				var redisRefreshToken = new(string)
				var err2 = redisClient.GetKey(redis.GenerateRedisKey(userName, gameId, true), redisRefreshToken)
				if err2 != nil {
					return true, "", "" // Hata olustugu icin Tokenlari yenilemeden gececek. Ama var olan Token dogru.
				}

				//RefreshToken Header'dan alinir.
				if strings.TrimSpace(refreshToken) != "" {
					var redisRefreshToken = new(string)
					var errRefreshToken = redisClient.GetKey(redis.GenerateRedisKey(userName, gameId, true), redisRefreshToken)
					if errRefreshToken == nil { //RefreshToken Redis'de var ise isleme devam edilir. Yok ise var olan Token ile devam edilir.
						if *redisRefreshToken == refreshToken { //Refresh Token da dogru ise Tokenlar yenilenir.
							//---------------SAVE CURRENT TOKEN & REFRESHTOKEN AS TOKEN_OLD, REFRESHTOKEN_OLD---------
							//Move Current Token to Token_OLD for 1 minute
							var currentRedisToken = new(string)
							var currentRedisRefreshToken = new(string)
							var errToken = redisClient.GetKey(redis.GenerateRedisKey(userName, gameId, false), currentRedisToken)
							if errToken != nil {
								return true, "", "" // Hata olustugu icin Tokeni yenilemeden gececek. Ama var olan Token dogru.
							}
							var errSetoOldToken = redisClient.SetKey(redis.GenerateRedisKey(userName, gameId, false)+"-Old", *currentRedisToken, 1*time.Minute)
							if errSetoOldToken != nil {
								return true, "", ""
							}
							//Move Current refreshToken to RefreshToken_OLD for 1 minute
							var errRefreshToken = redisClient.GetKey(redis.GenerateRedisKey(userName, gameId, true), currentRedisRefreshToken)
							if errRefreshToken != nil {
								return true, "", ""
							}
							var errSetRefreshTokenOld = redisClient.SetKey(redis.GenerateRedisKey(userName, gameId, true)+"-Old", *currentRedisRefreshToken, 1*time.Minute)
							if errSetRefreshTokenOld != nil {
								return true, "", ""
							}
							//------------------SAVED TOKEN_OLD---------------------------------------------
							//Create New Token
							newToken := config.GenerateToken(36)
							err = redisClient.SetKey(redis.GenerateRedisKey(userName, gameId, false), newToken, config.Config.TOKENEXPIRETIME)
							if err != nil {
								return true, "", "" // Hata olustugu icin Tokeni yenilemeden gececek. Ama var olan Token dogru.
							}

							//Create New RefreshToken
							newrefreshToken := config.GenerateToken(36)
							err = redisClient.SetKey(redis.GenerateRedisKey(userName, gameId, true), newrefreshToken, config.Config.REFRESHTOKENEXPIRETIME)
							if err != nil {
								return true, "", "" // Hata olustugu icin RefreshToken'i yenilemeden gececek. Ama var olan Token dogru.
							}

							return true, newToken, newrefreshToken
						}
					}
				}
			}
		}
		return true, "", ""
	}
	//Check Old Token
	var redisToken_Old = new(string)
	var errOld = redisClient.GetKey(redis.GenerateRedisKey(userName, gameId, false)+"-Old", redisToken_Old)
	if errOld != nil {
		return false, "", ""
	}
	if *redisToken_Old == tok { //Gelen Token-Old dogru ise
		return true, "", ""
	}
	return false, "", ""
}
