package model

type WSMessage struct {
	Type         string `json:"type"`                   // e.g. "chat", "move", "ping"
	Token        string `json:"token,omitempty"`        // Her mesajda gelen token
	RefreshToken string `json:"refreshToken,omitempty"` // Her mesajda gelen token
	UserName     string `json:"userName,omitempty"`     //UserName ya da UserID
	Content      string `json:"content"`                // Asıl mesaj içeriği
}

var MessageType = newMessageType()

func newMessageType() *messageType {
	return &messageType{
		Token:   "Token",
		System:  "System",
		Message: "Message",
		Move:    "Move",
	}
}

type messageType struct {
	Token   string
	System  string
	Message string
	Move    string
}
