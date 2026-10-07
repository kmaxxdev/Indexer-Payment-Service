package event

// Command - структура входящей команды от NestJS
type Command struct {
	Action string   `json:"action"` // Например: "add_wallets", "reload_all"
	Data   []string `json:"data"`   // Массив публичных ключей (если нужно)
}

// Response - структура ответа от Go-сервиса
type Response struct {
	Status  string   `json:"status"`            // "success" или "error"
	Action  string   `json:"action"`            // Повторяем экшен для контекста
	Message string   `json:"message,omitempty"` // Текст ошибки, если есть
	Wallets []string `json:"wallets,omitempty"` // Массив кошельков, которые мы успешно добавили
	Count   int      `json:"count"`             // Общее количество отслеживаемых кошельков
}
