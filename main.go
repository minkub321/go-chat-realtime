package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

type Message struct {
	Username string `json:"username"`
	Message  string `json:"message"`
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

var (
	clients = make(map[*websocket.Conn]string)
	mutex   = &sync.Mutex{}
)

var broadcast = make(chan Message)

func handleConnections(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("Error (Upgrade): %v", err)
		return
	}
	defer ws.Close()

	name := r.URL.Query().Get("name")
	if name == "" {
		name = "Anonymous"
	}

	mutex.Lock()
	clients[ws] = name
	mutex.Unlock()
	log.Printf("Client connected: %s", name)

	for {
		_, msg, err := ws.ReadMessage()
		if err != nil {
			mutex.Lock()
			log.Printf("Client disconnected: %s", clients[ws])
			delete(clients, ws)
			mutex.Unlock()
			break
		}

		m := Message{
			Username: name,
			Message:  string(msg),
		}
		broadcast <- m
	}
}

func handleMessages() {
	log.Println("Chat Hub is running...")
	for {
		msg := <-broadcast

		jsonMsg, err := json.Marshal(msg)
		if err != nil {
			log.Printf("Error (Marshal JSON): %v", err)
			continue
		}

		mutex.Lock()
		for client := range clients {
			err := client.WriteMessage(websocket.TextMessage, jsonMsg)
			if err != nil {
				log.Printf("Error (Write): %v", err)
				client.Close()
				delete(clients, client)
			}
		}
		mutex.Unlock()
	}
}

func serveHome(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	w.Write([]byte(`
	<html>
		<head><title>Go Chat (With Names)</title></head>
		<body style="font-family: sans-serif;">
			<h2>Go WebSocket Chat</h2>
			<ul id="messages" style="list-style: none; padding: 0; margin: 0; height: 300px; overflow-y: scroll; border: 1px solid #ccc; padding: 10px;"></ul>
			<form id="form" style="display: flex; margin-top: 10px;">
				<input type="text" id="input" style="flex-grow: 1; padding: 5px;" placeholder="Type a message...">
				<input type="submit" value="Send">
			</form>
			<script>
				let username = prompt("What's your name?");
				if (!username) {
					username = "Anonymous";
				}

				let ws = new WebSocket(` + "`" + `ws://localhost:8080/ws?name=${encodeURIComponent(username)}` + "`" + `);

				let form = document.getElementById("form");
				let input = document.getElementById("input");
				let messages = document.getElementById("messages");

				form.onsubmit = function(e) {
					e.preventDefault();
					if (input.value) {
						ws.send(input.value);
						input.value = "";
					}
				}

				ws.onmessage = function(e) {
					let li = document.createElement("li");
					let data = JSON.parse(e.data);
					li.innerHTML = ` + "`" + `<b>${data.username}:</b> ${data.message}` + "`" + `;
					messages.appendChild(li);
					messages.scrollTop = messages.scrollHeight; 
				}
			</script>
		</body>
	</html>
	`))
}


func main() {
	port := ":8080"

	http.HandleFunc("/", serveHome)
	http.HandleFunc("/ws", handleConnections)

	go handleMessages()

	log.Printf("Server starting on http://localhost%s\n", port)
	if err := http.ListenAndServe(port, nil); err != nil {
		log.Fatalf("Error (ListenAndServe): %v", err)
	}
}