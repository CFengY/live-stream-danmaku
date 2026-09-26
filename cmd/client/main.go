package main

import (
	"bufio"         // read input from stdin
	"encoding/json" //serilize and deserilize danmaku messages
	"flag"          // command line arguments
	"fmt"
	"net"
	"net/http"
	"net/url"   // parse url
	"os"        // operating system functions
	"os/signal" // handle signals

	"github.com/CFengY/livestream-danmaku/internal/config"
	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/CFengY/livestream-danmaku/internal/model"
	"github.com/gorilla/websocket" // websocket library
	"go.uber.org/zap"
)

// visitedFlags 返回本次运行中被显式设置过的 flag 名集合。
//
// 只有显式设置过的 flag 才应覆盖配置文件：否则 flag 的默认值会盖掉配置里的值。
func visitedFlags() map[string]bool {
	visited := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	return visited
}

// sendPacket 将业务数据封装成 WsPacket JSON 并通过 WebSocket 发送。
//
// 参数：c：已建立的 WebSocket 连接；msgType：弹幕或点赞等协议类型；data：对应消息类型的负载，允许为 nil。
// 返回：无返回值；发送失败时记录日志。
func sendPacket(c *websocket.Conn, msgType int, data interface{}) {
	// 1.data to JSON bytes
	// e.g. {"content": "hello"}
	dataBytes, _ := json.Marshal(data)

	// 2. construct websocket packet
	packet := model.WsPacket{
		Type: msgType,
		//json.RawMessage
		Data: dataBytes,
	}
	if err := c.WriteJSON(packet); err != nil {
		logger.Log.Error("[CLIENT]Failed to send", zap.Error(err))
	}
}

// main 启动交互式弹幕客户端，携带 JWT 建立连接并处理收发消息和退出信号。
//
// 参数：无函数参数；-port、-room、-token 分别覆盖配置里的 client.port、client.room
// 与 client.token（后者默认取自环境变量 DANMAKU_TOKEN）。
// 返回：无返回值；连接结束或收到中断信号时退出，配置缺失或连接失败时记录致命日志。
func main() {
	defaultConfig := flag.String("config-default", config.DefaultPath, "默认配置层路径")
	configPath := flag.String("config", config.OverlayPath, "本地覆盖层路径，可以不存在")
	host := flag.String("host", "", "服务端主机名，覆盖配置文件里的 client.host")
	port := flag.String("port", "", "服务端端口，覆盖配置文件里的 client.port")
	room := flag.String("room", "", "房间号，覆盖配置文件里的 client.room")
	token := flag.String("token", "", "JWT，覆盖配置文件与环境变量")
	flag.Parse()

	// 配置必须先于 logger 加载：日志格式本身是配置项。
	visited := visitedFlags()
	cfg, err := config.Load(*defaultConfig, *configPath, visited["config"])
	if err != nil {
		fmt.Fprintf(os.Stderr, "[CLIENT] 配置加载失败: %v\n", err)
		os.Exit(1)
	}
	if visited["host"] {
		cfg.Client.Host = *host
	}
	if visited["port"] {
		cfg.Client.Port = *port
	}
	if visited["room"] {
		cfg.Client.Room = *room
	}
	if visited["token"] {
		cfg.Client.Token = *token
	}

	logger.InitLogger(cfg.Log.Env)
	defer logger.Sync()

	if cfg.Client.Token == "" {
		logger.Log.Fatal("Set DANMAKU_TOKEN or pass -token after logging in")
	}

	// 1. server address
	//Scheme: protocol, Host: server address, Path: route
	u := url.URL{Scheme: "ws", Host: net.JoinHostPort(cfg.Client.Host, cfg.Client.Port), Path: "/ws"}
	q := u.Query()
	q.Set("room", cfg.Client.Room)
	u.RawQuery = q.Encode()

	// ws://localhost:8080/ws?room=1001
	logger.Log.Info("[CLIENT]Connecting to...", zap.String("url", u.String()))

	// 2. initiate connection (handshake)
	// Dial is like making a phone call, send a HTTP request with a header with upgrade:websocket
	// returns a conn (connection object) when connected
	c, _, err := websocket.DefaultDialer.Dial(u.String(), http.Header{"Authorization": []string{"Bearer " + cfg.Client.Token}})
	if err != nil {
		logger.Log.Fatal("[CLIENT]connecting failed", zap.Error(err))
	}
	defer c.Close()

	// 3. start a goroutine to listen for messages from server
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			_, message, err := c.ReadMessage()
			if err != nil {
				logger.Log.Error("[CLIENT]disconnected when receiving message", zap.Error(err))
				return
			}

			// 1. unwrap wsPacket
			var packet model.WsPacket
			if err := json.Unmarshal(message, &packet); err != nil {
				continue
			}
			// 2.unmarshal based on type
			switch packet.Type {

			case model.TypeDanmaku:
				var danmaku model.DanmakuMessage
				json.Unmarshal(packet.Data, &danmaku)
				logger.Log.Info("[Live Chat]", zap.String("content", danmaku.Content))

			case model.TypeStats:
				var stats model.StatsData
				json.Unmarshal(packet.Data, &stats)
				logger.Log.Info("[STATS]", zap.Int("Online", int(stats.Online)), zap.Int("Likes", int(stats.Likes)))
			}

			logger.Log.Info("[CLIENT]Please input:")
		}
	}()

	// 4. listen on interrupt signal (Ctrl+C)
	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)

	logger.Log.Info("[CLIENT]Connected Successfully! Now let's chat")
	logger.Log.Info("[CLIENT]Please input:")
	scanner := bufio.NewScanner(os.Stdin)

	// 5.start a goroutine to handle keyboard input, prevent select from blocking
	go func() {
		for scanner.Scan() {
			//send raw danmaku text,the server will wrap it into JSON with userid etc
			text := scanner.Text()
			if text == "1" {
				// ActionLike (103)
				// data:empty
				sendPacket(c, model.ActionLike, nil)
				logger.Log.Info("已点赞 ❤️")

			} else {
				// === Send Danmaku ===
				// type:TypeDanmaku (101)
				// notice：client only needs to fill in Content，other info including
				// ID/Time is filled by server
				msg := model.DanmakuMessage{
					Content: text,
				}
				sendPacket(c, model.TypeDanmaku, msg)
			}
			// err := c.WriteMessage(websocket.TextMessage, []byte(text))
			// if err != nil {
			// 	logger.Log.Println("[CLIENT]Failed to send message:", err)
			// 	return
			// }
		}
	}()

	// 6. block main routine, wait for disconnection or interruption
	for {
		select {
		case <-done:
			return
		case <-interrupt:
			// received Ctrl+C, send close message to server
			logger.Log.Info("[CLIENT]Closing connection...")
			err := c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			if err != nil {
				logger.Log.Info("[CLIENT]Failed to Close connection", zap.Error(err))
			}
			return
		}
	}
}
