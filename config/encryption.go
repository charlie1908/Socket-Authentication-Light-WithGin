package config

//https://medium.com/@jcox250/password-hash-salt-using-golang-b041dc94cb72
//go get github.com/google/uuid => Guid
import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"github.com/patrickmn/go-cache"
	"golang.org/x/crypto/bcrypt"
	"log"
	"sync"
	"time"
)

// var secretKey = shared.Config.SECRETKEY
var bytesChipper = Config.BYTES

func encode(b []byte) string {
	return base64.StdEncoding.EncodeToString(b)
}
func decode(s string) ([]byte, error) {
	data, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		//panic(err)
		return nil, err
	}
	return data, nil
}

func Encrypt(text, MySecret string) (string, error) {
	block, err := aes.NewCipher([]byte(MySecret))
	if err != nil {
		return "", err
	}
	plainText := []byte(text)
	cfb := cipher.NewCFBEncrypter(block, bytesChipper)
	cipherText := make([]byte, len(plainText))
	cfb.XORKeyStream(cipherText, plainText)
	return encode(cipherText), nil
}

// Decrypt method is to extract back the encrypted text
func Decrypt(text, MySecret string) (string, error) {
	block, err := aes.NewCipher([]byte(MySecret))
	if err != nil {
		return "", err
	}
	cipherText, err := decode(text)
	if err != nil {
		return "", err
	}
	cfb := cipher.NewCFBDecrypter(block, bytesChipper)
	plainText := make([]byte, len(cipherText))
	cfb.XORKeyStream(plainText, cipherText)
	return string(plainText), nil
}

func HashAndSalt(pwd []byte) string {

	// Use GenerateFromPassword to hash & salt pwd
	// MinCost is just an integer constant provided by the bcrypt
	// package along with DefaultCost & MaxCost.
	// The cost can be any value you want provided it isn't lower
	// than the MinCost (4)
	hash, err := bcrypt.GenerateFromPassword(pwd, bcrypt.MinCost)
	if err != nil {
		log.Println(err)
	}
	// GenerateFromPassword returns a byte slice so we need to
	// convert the bytes to a string and return it
	return string(hash)
}

func ComparePasswords(hashedPwd string, plainPwd []byte) bool {
	// Since we'll be getting the hashed password from the DB it
	// will be a string so we'll need to convert it to a byte slice
	byteHash := []byte(hashedPwd)
	err := bcrypt.CompareHashAndPassword(byteHash, plainPwd)
	if err != nil {
		log.Println(err)
		return false
	}

	return true
}

var mutexCache = cache.New(5*time.Minute, 10*time.Minute)

// go get github.com/patrickmn/go-cache
func GetUserMutex(userName string) *sync.Mutex {
	val, found := mutexCache.Get(userName)
	if found {
		return val.(*sync.Mutex)
	}

	mu := &sync.Mutex{}
	mutexCache.Set(userName, mu, cache.DefaultExpiration)
	return mu
}

func GenerateToken(n int) string {
	if n <= 0 {
		return ""
	}

	byteLen := (n + 1) / 2 // hex gives 2 chars per byte
	bytes := make([]byte, byteLen)
	_, err := rand.Read(bytes)
	if err != nil {
		return ""
	}
	return hex.EncodeToString(bytes)[:n]
}
