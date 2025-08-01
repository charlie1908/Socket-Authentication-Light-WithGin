package main

import (
	"encoding/json"
	"fmt"
	"github.com/gin-gonic/gin"
	"goSocket/authorization"
	"goSocket/config"
	"goSocket/model"
	"goSocket/redis"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second    // Pong için max bekleme süresi (heartBeath kullanır)
	pingPeriod     = (pongWait * 9) / 10 // Yaklaşık 54 saniyede bir ping atılacak
	reconnectGrace = 60 * time.Second    // Disconnect sonrası reconnect izni (60s)
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

/*
Her Client yapısının kendi sync.Mutex'ine sahip olması, sadece o istemciye ait işlemlerin birbirini engellemesini sağlar.
Bu, diğer istemcilerin işlemlerini etkilemeden, her istemcinin kendi işlemlerini güvenli bir şekilde gerçekleştirmesine olanak tanır.
*/
type Client struct {
	conn           *websocket.Conn
	name           string
	room           *Room
	disconnectedAt *time.Time
	mutex          sync.Mutex
	writeChan      chan []byte // ✅ yeni eklendi
}

type Room struct {
	name    string
	clients []*Client
	started bool
	mutex   sync.Mutex
}

var (
	rooms     = make(map[string]*Room)
	roomMutex sync.Mutex
)

func main() {
	//redisPass, _ := config.Decrypt(config.Config.REDISPASSWORD, config.Config.SECRETKEY)
	//encryptRedisUrl, _ := config.Encrypt("127.0.0.1:6379", config.Config.SECRETKEY)
	//fmt.Println(redisPass)
	//fmt.Println(encryptRedisUrl)

	r := gin.Default()

	// Diğer endpointler
	// Token kontrolü yapılacak route
	r.GET("/rooms", tokenMiddleware(), getRooms)
	r.GET("/ws", handleWebSocket)
	r.Static("/static", "./static") // Serve index.html
	// Ana sayfa yönlendirmesi
	r.GET("/", func(c *gin.Context) {
		c.File("./static/index.html")
	})
	r.Run(":8080") // 8080 portunda çalıştır
}

func tokenMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		token := c.Query("token") // URL'den al, istersen Header da olur

		if token != "123456" {
			c.JSON(401, gin.H{"error": "Geçersiz token"})
			c.Abort() // Devam ettirme
			return
		}

		// Devam etmesine izin ver
		c.Next()
	}
}

func handleWebSocket(c *gin.Context) {
	roomName := c.Query("room")
	userName := c.Query("name")

	token := c.Query("token")

	if roomName == "" || userName == "" {
		c.String(http.StatusBadRequest, "Missing room or name")
		return
	}

	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		c.String(400, "WebSocket upgrade failed: %s", err)
		return
	}

	/*	SetReadDeadline ve SetPongHandler fonksiyonları, istemcinin bağlantısının canlı olup olmadığını kontrol etmek için kullanılır.
		Ancak, bu kontrol mekanizmasının çalışabilmesi için heartBeath fonksiyonunun çalışarak düzenli olarak ping mesajları göndermesi gerekmektedir.
		Aksi takdirde, istemciden pong mesajı alınamaz ve bağlantının durumu tespit edilemez.*/

	// ReadLimit ve Okuma zaman aşımı
	conn.SetReadLimit(4096)                        //Max Socket ile tasinacak data buyuklugu. Duruma gore arttirilabilir..
	conn.SetReadDeadline(time.Now().Add(pongWait)) //Onumuzdeki 60sn icin pong suresi bekler. Pong donmez(okuma gerceklesmez) ise Connection otomatik kapanir.
	conn.SetPongHandler(func(string) error {       //Gelen pongdan sonra baglanti saglikli sayiliyor
		// Gelen pong olursa okuma zaman aşımını yenile
		conn.SetReadDeadline(time.Now().Add(pongWait)) // Socket timeout suresini bir 60sn daha uzatiliyor..
		//fmt.Println("✅ Socket Set PongHandler:")
		return nil
	})

	client, err := joinRoom(roomName, userName, token, conn)
	//client, err := joinRoom(roomName, userName, conn)
	if err != nil {
		msg := model.WSMessage{
			Type:    model.MessageType.System,
			Content: "Could not join room: " + err.Error(),
		}
		if msgBytes, err := json.Marshal(msg); err == nil {
			conn.WriteMessage(websocket.TextMessage, msgBytes)
		}
		//conn.WriteMessage(websocket.TextMessage, []byte("Could not join room: "+err.Error()))
		conn.Close()
		return
	}
	client.writeChan = make(chan []byte, 64)
	//Client'a ait acilan writeChan'i dinler. Her client'a ait channel dinlenerek, kendisine mesaj atilir..
	go writePump(client) // ✅ writePump başlat

	//Join islemi gerceklesebilir ise Token ve RefreshToken yaratilir..
	token, refreshToken, errToken := createTokenAndRefreshTokenByUser(userName)
	if errToken != nil || token == "" || refreshToken == "" {
		c.String(http.StatusBadRequest, "Token creation failed")
		return
	}

	/*joinMsg := model.WSMessage{
		Type:    "system",
		Content: client.name + " joined the room.",
	}*/
	//----------------------------

	//HER CLINET ICIN HEARTBEAT
	// heartBeath başlat (ping/pong mekanizması)
	go heartBeath(client, conn)

	// ✅ 1. “Joined” system mesajını yayınla
	//go client.room.broadcast(client, client.name+" joined the room.", true, true)
	//go client.room.broadcast(client, joinMsg, true, true)

	// ✅ 2. Token mesajı sadece client’a gönder
	go func() {
		if ok := sendTokenRefreshToSender(client, token, refreshToken); !ok {
			fmt.Println("❌ Token ve RefreshToken mesajı gönderilemedi:", client.name)
		} else {
			fmt.Println("✅ Token ve RefreshToken mesajı başarıyla gönderildi:", client.name)
		}
	}()

	defer func() {
		client.mutex.Lock()
		now := time.Now()
		client.disconnectedAt = &now //Bu client ne zaman disconnect olmus.

		if client.conn == conn && client.conn != nil {
			client.conn.Close() //Eger halen ayni connection var ise kapat
			client.conn = nil

			//Cikan Player'in Token'i silinir..
			//mesela b client => c client ile yeniden join olur ise => c'nin connection'i =>> b'nin yeni connection'i olacagi icin client.conn != conn'dan farkli olacaktir..Boylece Token'i Redisden silinmez...
			go deleteTokenAndRefreshTokenByUser(client.name)
		}
		client.mutex.Unlock()

		// Odadaki herkese “Left” mesajı gönder
		leaveMsg := model.WSMessage{
			Type:    model.MessageType.System,
			Content: client.name + " odadan çıktı.",
		}

		// “Left” mesajını yayınla. Herkese duyur..
		//go client.room.broadcast(nil, client.name+" odadan çıktı.", false, true)
		go client.room.broadcast(nil, leaveMsg, false, true)
		//client.room.broadcast(nil, leaveMsg, false, true)

		// Oyuncu sayısı < 4 olduysa oyunu durdur
		client.room.mutex.Lock()
		activeCount := 0
		for _, c := range client.room.clients {
			c.mutex.Lock()
			if c.conn != nil {
				activeCount++
			}
			c.mutex.Unlock()
		}
		if activeCount < 4 && client.room.started {
			client.room.started = false
			stopMsg := model.WSMessage{
				Type:    model.MessageType.System,
				Content: "Oyuncu sayısı yetersiz. Oyun durduruldu.",
			}
			go client.room.broadcast(nil, stopMsg, false, true)
			//client.room.broadcast(nil, stopMsg, false, true)
		}
		client.room.mutex.Unlock()
	}()

	/*
			Döngü WebSocket üzerinden mesajları sürekli okur.
		    Hata olursa bağlantıyı keser.
		    Oyun başlamamışsa oyuncuya beklemesini söyleyen mesaj atar.
		    Oyun başladıysa mesajı odadaki diğer oyunculara yayınlar.
	*/
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			fmt.Println("📌 Read error for", client.name, ":", err)
			break
		}

		//1. Gelen mesaj Deserilize edilir
		var parsedMesage model.WSMessage
		if err := json.Unmarshal(msg, &parsedMesage); err != nil {
			//client.conn.WriteMessage(websocket.TextMessage, []byte("Hatalı mesaj formatı"))
			msg := model.WSMessage{
				Type:    model.MessageType.System,
				Content: "Hatalı mesaj formatı!",
			}
			if msgBytes, err := json.Marshal(msg); err == nil {
				select {
				case client.writeChan <- msgBytes:
				case <-time.After(500 * time.Millisecond):
					fmt.Println("⏱️ Format hatası mesajı yazılamadı:", client.name)
				}
				/*default:
					fmt.Println("❗ Format hatası mesajı atılamadı:", client.name)
				}*/
			}
			continue
		}

		// 2. Token doğrulama ve yenileme kontrolü
		ok, newToken, newRefresh := authorization.ValidateToken(parsedMesage.Token, client.name, client.room.name, parsedMesage.RefreshToken)
		if !ok {
			go kickClientWithReason(client, "Geçersiz Token. Lütfen tekrar giriş yapın!")
			// 🚫 Hemen room.clients listesinden çıkar
			client.room.mutex.Lock()
			newClients := client.room.clients[:0]
			for _, c := range client.room.clients {
				if c != client {
					newClients = append(newClients, c)
				}
			}
			client.room.clients = newClients
			client.room.mutex.Unlock()
			continue
		}

		// 3. Oyun başlamış mı kontrolü
		client.room.mutex.Lock()
		started := client.room.started

		activeCount := 0
		for _, c := range client.room.clients {
			c.mutex.Lock()
			if c.conn != nil {
				activeCount++
			}
			c.mutex.Unlock()
		}

		client.room.mutex.Unlock()

		//if !started {
		if !started || activeCount < 4 {
			msg := model.WSMessage{
				Type:    model.MessageType.System,
				Content: "Henüz 4 kişi olmadı. Bekleniyor...",
			}
			if msgBytes, err := json.Marshal(msg); err == nil {
				select {
				case client.writeChan <- msgBytes:
				default:
					fmt.Println("⚠️ Bekleme mesajı iletilemedi:", client.name)
					client.mutex.Lock()
					client.conn.Close()
					client.conn = nil
					now := time.Now()
					client.disconnectedAt = &now
					client.mutex.Unlock()
				}
			}
			continue
		}

		//Broad Cast isleminden once Token Kontrolu Yapilir..

		// 3. Token ve RefreshToken yenilendiyse kullanıcıya bildir!
		if newToken != "" && newRefresh != "" {
			go func() {
				if ok := sendTokenRefreshToSender(client, newToken, newRefresh); !ok {
					fmt.Println("❌ Token yenileme mesajı gönderilemedi:", client.name)
				} else {
					fmt.Println("✅ Token yenileme mesajı başarıyla gönderildi:", client.name)
				}
			}()
		}

		//------------------------
		// Chat mesajı: 4 kişi olduktan sonra broadcast edilsin
		// 4. Broadcast işlemi
		//Yeni bir Mesaj olarak atilsin ki Token ve RefreshToken gibi clientdan gelen degerler publish edilmesin
		sendingMsg := model.WSMessage{
			Type:     parsedMesage.Type,
			Content:  parsedMesage.Content,
			UserName: parsedMesage.UserName,
		}
		client.room.broadcast(client, sendingMsg, true, false)
		//client.room.broadcast(client, parsedMesage, true, false)
		//client.room.broadcast(client, string(msg), true, false)
	}
}

// Oyuncuyu odaya alma islemi
/*
   1-) Oda varsa al, yoksa oluştur.
   2-) Oda mutex’i ile odadaki listeyi koru.
   3-) Kopuk ve süresi dolmuş client’ları temizle.
   4-) Aynı isimde client varsa reconnect et veya hata ver.
   5-) Oda doluysa hata ver.
   6-) Yeni client oluşturup ekle.
   7-) 4 oyuncu tamam ise oyunu başlat.
   8-) Son olarak client’ı döndür.
*/
func joinRoom(roomName, userName, token string, conn *websocket.Conn) (*Client, error) {

	//1. Oda yoksa yaratilir..
	roomMutex.Lock()
	room, exists := rooms[roomName]
	if !exists {
		room = &Room{name: roomName}
		rooms[roomName] = room
	}
	roomMutex.Unlock()

	room.mutex.Lock()
	defer room.mutex.Unlock()

	now := time.Now()

	// 2) “Stale” (reconnectGrace süresi dolmuş, zaman aşımına uğramış) client’ları temizle
	room.cleanStaleClients(now)
	/*	cleaned := room.clients[:0]
		for _, c := range room.clients {
			c.mutex.Lock()
			stale := c.conn == nil && c.disconnectedAt != nil && now.Sub(*c.disconnectedAt) > reconnectGrace
			c.mutex.Unlock()
			if !stale {
				cleaned = append(cleaned, c)
			}
		}
		room.clients = cleaned*/

	// 3) Aynı isimle önceden bağlanan var mı, reconnectGrace içinde mi?
	for _, c := range room.clients {
		c.mutex.Lock()
		if c.name == userName {
			// Token eşleşmiyorsa bu farklı biri: reddet
			// Farkli bir kullanici mi yoksa ayni kullanici baska bir tabda mi oyunu aciyor. Not: Farkli bir browser veye makinada acmak ister ise ve cikmamis ise kabul olmaz. Cikmis ise Token silindigi icin kabul olur..
			if !IsSameClientToken(userName, token) {
				c.mutex.Unlock()
				/*	// 🔔 Yeni gelen kullanıcıya bilgilendirme
					msg := model.WSMessage{
						Type:    model.MessageType.System,
						Content: "Bu kullanıcı adı baskasina ait.",
					}
					if msgBytes, err := json.Marshal(msg); err == nil {
						conn.SetWriteDeadline(time.Now().Add(writeWait))
						_ = conn.WriteMessage(websocket.TextMessage, msgBytes)
					}*/
				//Disardan ya da icerden acilan taba burdan hata firlatarak mesaj atilir..Defer() yakaliyor..
				return nil, fmt.Errorf("Bu kullanıcı zaten kullanımda.")
			}

			//Su kodda d ile giren useri c useri seklinde tekrar join etmek isterseniz önce alttaki gibi c connection d'nin yeni aldigi connection ile setlenir.
			//Sonra c'nin eski connectioni kapanır.[o.Close()] Bu durumda defer() devereye girer ve c'nin tokenini da silerdi ama bir kosul koyduk[if client.conn == conn && client.conn != nil]. Artik silemez cunku c'nin connectioni kendi connectioni degil! d'nin yeni connectioni..
			//Sonra d connection kapanır(kickClientWithReason) ve tokeni silinir.
			// ✅ Token eşleşiyorsa: yeni sekme → eski bağlantı kapanır, yeni aktif olur
			oldConn := c.conn
			c.conn = conn
			c.disconnectedAt = nil
			c.writeChan = make(chan []byte, 64)
			c.mutex.Unlock()

			// 🔌 Eski bağlantıyı nazikçe kapat
			msg := model.WSMessage{
				Type:    model.MessageType.System,
				Content: "Bağlantınız başka bir sekmeye taşındı.",
			}
			if msgBytes, err := json.Marshal(msg); err == nil {
				oldConn.SetWriteDeadline(time.Now().Add(writeWait))
				err = oldConn.WriteMessage(websocket.TextMessage, msgBytes)
				if err != nil {
					fmt.Println("🚫 Kick message iletilemedi:", err)
				}
			}

			if oldConn != nil {
				go func(o *websocket.Conn) {
					time.Sleep(200 * time.Millisecond)
					_ = o.WriteMessage(websocket.CloseMessage,
						websocket.FormatCloseMessage(websocket.CloseNormalClosure, "Bağlantınız başka bir sekmeden taşındı."))
					o.Close()
				}(oldConn)
			}
			//Eski User'i yani Yerine Getirilen User'i Kickle-------------

			// 🟢 Herkese duyuru
			rejoinMsg := model.WSMessage{
				Type:    model.MessageType.System,
				Content: c.name + " başka bir sekmeden yeniden katıldı.",
			}
			go room.broadcast(nil, rejoinMsg, false, true)

			// 🧮 Aktif kişi sayısı → 4 olduysa oyunu başlat
			activeCount := 0
			for _, cc := range room.clients {
				cc.mutex.Lock()
				if cc.conn != nil {
					activeCount++
				}
				cc.mutex.Unlock()
			}
			if !room.started && activeCount == 4 {
				room.started = true
				startMsg := model.WSMessage{
					Type:    model.MessageType.System,
					Content: "Oyun başladı! Artık mesaj atabilirsiniz.",
				}
				go room.broadcast(nil, startMsg, false, true)
			}
			return c, nil
		}
		c.mutex.Unlock()
	}

	// 4) Toplam oyuncu sayısını (aktif + reconnectGrace içindeki) hesapla
	total := 0
	for _, c := range room.clients {
		c.mutex.Lock()
		if c.conn != nil || (c.disconnectedAt != nil && now.Sub(*c.disconnectedAt) < reconnectGrace) {
			total++
		}
		c.mutex.Unlock()
	}
	if total >= 4 {
		//-----------Eski kullanici var ise dusurulur..
		return nil, fmt.Errorf("Room is full")
	}

	// 5) Yeni Client oluştur ve odaya ekle
	client := &Client{
		conn:      conn,
		name:      userName,
		room:      room,
		writeChan: make(chan []byte, 64), // 64 kapasiteli buffered kanal
	}
	room.clients = append(room.clients, client)

	// 6. Katıldığını duyur
	// Mesajları sırayla göndermek için hemen yayınla (4. oyuncu olsa bile önce "joined")
	joinMsg := model.WSMessage{
		Type:    model.MessageType.System,
		Content: client.name + " joined the room.",
	}
	go room.broadcast(client, joinMsg, true, true)

	// 7) Eğer tam 4'e ulaştıysak oyunu başlat
	if total+1 == 4 && !room.started {
		room.started = true

		startMessage := model.WSMessage{
			Type:    model.MessageType.System,
			Content: "Oyun başladı! Artık mesaj atabilirsiniz.",
		}
		//go room.broadcast(nil, "Oyun başladı! Artık mesaj atabilirsiniz.", false, true)
		go room.broadcast(nil, startMessage, false, true)
	}

	return client, nil
}

func IsSameClientToken(userName, token string) bool {
	gameId := config.Config.GAMEID
	redisClient := redis.GetRedisClient()
	var redisToken = new(string)
	if err := redisClient.GetKey(redis.GenerateRedisKey(userName, gameId, false), redisToken); err != nil {
		//return false
		//Client cikali 60sn az bir sure olmus ve halen room.clientslar icinde bulunmaktadir.
		return true // Token yok ise kullanici online degildir. Baska yerden girisine izin verilmesi icin yapildi..
	}
	return *redisToken == token
}

/*
   .Odadaki kopmuş bağlantıları temizlenir
   .Yeterli aktif oyuncu varsa mesajı yayınlanir
   .Sorun yaşayan istemcileri pasif duruma geçirilir
*/

/*
   1. Token kontrolü başarısız olduğunda önce mesajı gönder, ardından connection'ı dışarıdan (async) kapat.
   2. Broadcast'te stale bağlantıları temizlemeden önce snapshot alın (deadlock önlenir).
   3. Token expired olan user disconnect edilmeden önce mesaj garanti olarak iletilir.
*/

// broadcast: sender nil ise “sistem” mesajı,
// excludeSender: true ise gönderen kendi mesajını almaz
// allowWhenLessThan4: true ise <4 kişide bile yayınlanır, false ise 4'ten önce chat iletmez
func (r *Room) broadcast(sender *Client, message model.WSMessage, excludeSender bool, allowWhenLessThan4 bool) {
	now := time.Now()
	r.cleanStaleClients(now)

	r.mutex.Lock()
	clients := append([]*Client{}, r.clients...) // Snapshot
	r.mutex.Unlock()

	activeCount := 0
	for _, c := range clients {
		c.mutex.Lock()
		if c.conn != nil {
			activeCount++
		}
		c.mutex.Unlock()
	}

	if !allowWhenLessThan4 && activeCount < 4 {
		return
	}

	for _, c := range clients {
		go func(cl *Client) {
			cl.mutex.Lock()
			defer cl.mutex.Unlock()

			if cl.conn == nil || (excludeSender && sender != nil && cl == sender) {
				return
			}

			outgoing := message
			if sender != nil {
				outgoing.Content = sender.name + ": " + message.Content
				outgoing.UserName = sender.name
			}

			msgBytes, err := json.Marshal(outgoing)
			if err != nil {
				fmt.Println("Broadcast JSON encode error:", err)
				return
			}

			select {
			case cl.writeChan <- msgBytes:
			case <-time.After(500 * time.Millisecond):
				fmt.Println("⏱️ Broadcast mesajı kuyruğa alınamadı:", cl.name)
				cl.conn.Close()
				cl.conn = nil
				now := time.Now()
				cl.disconnectedAt = &now
			}
			/*default:
				fmt.Println("⚠️ writeChan dolu, mesaj atılamadı:", cl.name)
				cl.conn.Close()
				cl.conn = nil
				now := time.Now()
				cl.disconnectedAt = &now
			}*/
		}(c)
	}
}

func sendTokenRefreshToSender(sender *Client, token, refreshToken string) bool {
	if sender == nil || token == "" || refreshToken == "" {
		return false
	}

	msg := model.WSMessage{
		Type:         model.MessageType.Token,
		Content:      "Token yenilendi",
		UserName:     sender.name,
		Token:        token,
		RefreshToken: refreshToken,
	}

	msgBytes, err := json.Marshal(msg)
	if err != nil {
		fmt.Println("Token refresh marshal error:", err)
		return false
	}

	// Kanal üzerinden güvenli gönderim
	select {
	case sender.writeChan <- msgBytes:
		return true
	case <-time.After(500 * time.Millisecond):
		fmt.Println("❌ Token mesajı kuyruğa alınamadı:", sender.name)
		return false
	}
	/*default:
		fmt.Println("❌ Token yenileme mesajı kuyruğa alınamadı:", sender.name)
		return false
	}*/
}

/*Ping Gönderimi: heartBeath, belirli aralıklarla istemcilere ping mesajları gönderir. Bu, istemcinin hâlâ bağlantıda olup olmadığını kontrol etmek için kullanılır.
  Pong Yanıtı: İstemci, sunucudan gelen ping mesajına yanıt olarak pong mesajı gönderir. Sunucu, bu pong mesajını alarak istemcinin aktif olduğunu anlar.
  Zaman Aşımı Yönetimi: Eğer belirli bir süre içinde pong mesajı alınmazsa, SetReadDeadline sayesinde bağlantı zaman aşımına uğrar ve kapatılır.*/

func heartBeath(client *Client, myConn *websocket.Conn) {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		client.mutex.Lock()
		if client.conn == myConn && client.conn != nil { //Client'in connection degismemis ise ve halen acik ise kapatilir. Yani bosuna 2 kere kapatma olmaz. Write islemi timeout alir ise ve connection nil'e set edilirse bir daha defer altinda connection Close() edilmez.
			client.conn.Close()
			client.conn = nil
			now := time.Now()
			client.disconnectedAt = &now //Baglantinin kesildigi zamani kaydedip 60sn bekliyoruz. Bu zaman araliginda baska bir client oyuna giremiyor.
		}
		client.mutex.Unlock()
	}()

	for range ticker.C { //HeartBeat'in atildigi zaman araligi...
		client.mutex.Lock()
		// Eğer bağlantı değiştiyse bu heartBeath artık geçersiz
		if client.conn != myConn {
			client.mutex.Unlock()
			return // Bu cagrilinca => defer func() cagrilmis olunur...
		}
		// “Canlı” olduğundan emin olmak için ping gönderelim
		client.conn.SetWriteDeadline(time.Now().Add(writeWait))     //Yazma islemi icin tanimlanan zaman asimi..
		err := client.conn.WriteMessage(websocket.PingMessage, nil) //Ping mesaji gonderilir.
		if err != nil {
			// Ping başarısızsa bağlantıyı kapat ve “kopma” zamanını kaydet
			now := time.Now()
			client.disconnectedAt = &now
			client.conn.Close()
			client.conn = nil
			client.mutex.Unlock()
			return // Bu cagrilinca => defer func() cagrilmis olunur...
		}
		client.mutex.Unlock()
	}
}

// Connection'i olmayan ve 1 dakkadan fazladir disconnect olan oyuncular temizlenir!
func (r *Room) cleanStaleClients(now time.Time) {
	cleaned := r.clients[:0]
	for _, c := range r.clients {
		c.mutex.Lock()
		stale := c.conn == nil && c.disconnectedAt != nil && now.Sub(*c.disconnectedAt) > reconnectGrace
		c.mutex.Unlock()
		if !stale {
			cleaned = append(cleaned, c)
		}
	}
	r.clients = cleaned
}

func getRooms(c *gin.Context) {
	roomMutex.Lock()
	defer roomMutex.Unlock()

	var roomNames []string
	for name := range rooms {
		roomNames = append(roomNames, name)
	}

	c.JSON(200, roomNames)
}

func createTokenAndRefreshTokenByUser(userName string) (string, string, error) {
	gameId := config.Config.GAMEID
	var token = config.GenerateToken(36)
	var refreshToken = config.GenerateToken(36)
	redisClient := redis.GetRedisClient()
	var err2 = redisClient.SetKey(redis.GenerateRedisKey(userName, gameId, false), token, config.Config.TOKENEXPIRETIME) // SET TOKEN TO THE REDIS WITH EXPIRETIME
	if err2 != nil {
		return "", "", err2
	}
	//RefreshToken
	var err3 = redisClient.SetKey(redis.GenerateRedisKey(userName, gameId, true), refreshToken, config.Config.REFRESHTOKENEXPIRETIME) // SET REFRESHTOKEN TO THE REDIS WITH EXPIRETIME
	if err3 != nil {

		return "", "", err3
	}
	return token, refreshToken, nil
}

// defer() ile cikan client'in varsa token'i silinir..
func deleteTokenAndRefreshTokenByUser(userName string) bool {
	gameId := config.Config.GAMEID
	redisClient := redis.GetRedisClient()
	var err = redisClient.DeleteKey(redis.GenerateRedisKey(userName, gameId, false)) // Delete TOKEN From The REDIS By User
	if err != nil {
		return false
	}
	//RefreshToken
	var err2 = redisClient.DeleteKey(redis.GenerateRedisKey(userName, gameId, true)) // Delete REFRESHTOKEN From The REDIS By User
	if err2 != nil {

		return false
	}
	return true
}

// Bu calisinca handleWebSocket()'in defer() function'i da cagriliyor
func kickClientWithReason(client *Client, reason string) {
	client.mutex.Lock()
	defer client.mutex.Unlock()

	if client.conn != nil {
		msg := model.WSMessage{
			Type:    model.MessageType.System,
			Content: reason,
		}
		if msgBytes, err := json.Marshal(msg); err == nil {
			client.conn.SetWriteDeadline(time.Now().Add(writeWait))
			err = client.conn.WriteMessage(websocket.TextMessage, msgBytes)
			if err != nil {
				fmt.Println("🚫 Kick message iletilemedi:", err)
			}
		}

		//handleWebSocket()'in defer() function'i hata(err) firlatildigi icin cagrilir..
		_ = client.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, reason))

		client.conn.Close()
		client.conn = nil
		now := time.Now()
		client.disconnectedAt = &now

		//Kicklenen Player'in Token'i silinir..
		go deleteTokenAndRefreshTokenByUser(client.name)
	}
}

/*func kickBeforeClientWithReason(client *Client, reason string) {
	client.mutex.Lock()

	// 🔌 Bağlantıyı kapat
	if client.conn != nil {
		msg := model.WSMessage{
			Type:    model.MessageType.System,
			Content: reason,
		}
		if msgBytes, err := json.Marshal(msg); err == nil {
			client.conn.SetWriteDeadline(time.Now().Add(writeWait))
			_ = client.conn.WriteMessage(websocket.TextMessage, msgBytes)
		}
		_ = client.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, reason))
		client.conn.Close()
		client.conn = nil
	}

	// ⏱ Disconnect zamanı
	now := time.Now()
	client.disconnectedAt = &now
	client.mutex.Unlock()

	// 🧹 Room listesinden çıkar
	client.room.mutex.Lock()
	newClients := client.room.clients[:0]
	for _, c := range client.room.clients {
		if c != client {
			newClients = append(newClients, c)
		}
	}
	client.room.clients = newClients
	client.room.mutex.Unlock()

	// 📢 Diğer kullanıcılara bildir
	leaveMsg := model.WSMessage{
		Type:    model.MessageType.System,
		Content: client.name + " odadan çıkarıldı.",
	}
	go client.room.broadcast(nil, leaveMsg, false, true)

	// ⛔ Oyun durumu kontrolü
	client.room.mutex.Lock()
	activeCount := 0
	for _, c := range client.room.clients {
		c.mutex.Lock()
		if c.conn != nil {
			activeCount++
		}
		c.mutex.Unlock()
	}
	if activeCount < 4 && client.room.started {
		client.room.started = false
		stopMsg := model.WSMessage{
			Type:    model.MessageType.System,
			Content: "Oyuncu sayısı yetersiz. Oyun durduruldu.",
		}
		go client.room.broadcast(nil, stopMsg, false, true)
	}
	client.room.mutex.Unlock()
}*/

// Her client icin ayri bir channel acilir. Her client'a kendi channelindan mesaj atilir..
func writePump(client *Client) {
	for msg := range client.writeChan {
		client.mutex.Lock()
		if client.conn != nil {
			client.conn.SetWriteDeadline(time.Now().Add(writeWait))
			err := client.conn.WriteMessage(websocket.TextMessage, msg)
			if err != nil {
				fmt.Println("⚠️ WritePump error for", client.name, ":", err)
				client.conn.Close()
				client.conn = nil
				now := time.Now()
				client.disconnectedAt = &now
			}
		}
		client.mutex.Unlock()
	}
}
