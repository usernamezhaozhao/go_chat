package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

type Server struct {
	Address string
	Port    int
	//在线列表
	OnlineMap map[string]*User
	//锁
	MapLock sync.RWMutex
	//管道
	BroadcastChannel chan string
}

func NewServer(address string, port int) *Server {
	server := &Server{
		Address:          address,
		Port:             port,
		OnlineMap:        make(map[string]*User),
		BroadcastChannel: make(chan string),
	}
	return server
}

func (s *Server) GetUsers() {
	for _, user := range s.OnlineMap {
		fmt.Print(user.Name)
	}
}

func (s *Server) GetUser(name string) {
	user, ok := s.OnlineMap[name]
	if !ok {
		fmt.Print(user.Name)
	}
}

func (s *Server) SetUser(name string, target string) {
	_, ok := s.OnlineMap[name]
	if ok {
		fmt.Print("不存在这个人")
	} else {
		s.OnlineMap[target] = s.OnlineMap[name]
		delete(s.OnlineMap, name)
	}
}

func PrintServer(server *Server) {
	fmt.Printf("地址%s:端口%d\n", server.Address, server.Port)
}

func FailprintServer(server *Server) {
	fmt.Printf("地址%s:端口%d进行连接存在错误\n", server.Address, server.Port)
}

func SuccessprintServer(server *Server) {
	fmt.Printf("地址%s:端口%d进行连接......\n", server.Address, server.Port)
}

func (server *Server) Handlerconn(conn net.Conn) {
	// fmt.Println(
	// 	conn.LocalAddr().Network(),
	// 	conn.LocalAddr().String())

	username := conn.RemoteAddr().String()
	user := NewUser(username, conn)
	// 将用户加入在线列表
	//加解锁
	server.MapLock.Lock()
	server.OnlineMap[username] = user
	server.MapLock.Unlock()
	defer func() {
		server.MapLock.Lock()
		delete(server.OnlineMap, user.Name)
		server.MapLock.Unlock()
		close(user.Ch) // 关闭用户通道，使其退出 ListenMessage
		fmt.Println("用户 %s 已退出", user.Name)
		msg := fmt.Sprintf("用户 %s 已退出", user.Name)
		server.MapLock.RLock()
		for _, user := range server.OnlineMap {
			select {
			case user.Ch <- msg:
			default:
				// 用户通道已满或关闭，跳过
			}
		}
		server.MapLock.RUnlock()
	}()
	// 广播上线消息
	server.BroadcastChannel <- fmt.Sprintf("【系统】用户 %s 上线了,私聊:/to <用户名> <消息> 查询:/list", user.Name)
	// 读取客户端消息
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		// 每次读取前重新设置读超时
		conn.SetReadDeadline(time.Now().Add(5 * time.Minute))

		msg := strings.TrimSpace(scanner.Text())
		if msg == "" {
			continue
		}
		if server.handleCommand(user, msg) {
			continue // 命令已处理，不再广播
		}
		// 将消息广播给所有用户
		server.BroadcastChannel <- fmt.Sprintf("[%s]: %s", user.Name, msg)
	}
	// 检查是否因超时导致的错误
	if err := scanner.Err(); err != nil {
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			fmt.Printf("用户 %s 读超时，断开连接", user.Name)
		} else {
			fmt.Printf("用户 %s 读取错误: %v", user.Name, err)
		}
	}

	if err := scanner.Err(); err != nil {
		fmt.Printf("读取消息错误: %v", err)
	}
}

// handleCommand 处理客户端命令，返回 true 表示已处理（无需广播），false 表示未处理（应广播）
func (server *Server) handleCommand(user *User, msg string) bool {
	// 提取命令和参数
	fields := strings.Fields(msg)
	if len(fields) == 0 {
		return false
	}
	cmd := fields[0]

	switch cmd {
	case "/to":
		// 私聊：/to <用户名> <消息>
		if len(fields) < 3 {
			user.Ch <- "私聊格式错误，请使用：/to <用户名> <消息>"
			return true
		}
		targetName := fields[1]
		privateMsg := strings.Join(fields[2:], " ") // 剩余部分作为消息，支持空格

		server.MapLock.RLock()
		targetUser, ok := server.OnlineMap[targetName]
		server.MapLock.RUnlock()
		if !ok {
			user.Ch <- fmt.Sprintf("用户 %s 不在线", targetName)
			return true
		}

		// 发送私聊消息
		privateMsgFormatted := fmt.Sprintf("[私聊] %s 对你说: %s", user.Name, privateMsg)
		targetUser.Ch <- privateMsgFormatted
		user.Ch <- fmt.Sprintf("你私聊 %s: %s", targetName, privateMsg)
		return true

	case "/nick":
		// 改名：/nick <新昵称>
		if len(fields) < 2 {
			user.Ch <- "昵称修改格式错误，请使用：/nick <新昵称>"
			return true
		}
		newName := strings.TrimSpace(fields[1])
		if newName == "" {
			user.Ch <- "昵称不能为空"
			return true
		}

		server.MapLock.Lock()
		// 检查新名字是否已被占用
		if _, exists := server.OnlineMap[newName]; exists {
			server.MapLock.Unlock()
			user.Ch <- fmt.Sprintf("昵称 %s 已被使用，请换一个", newName)
			return true
		}

		// 执行改名
		oldName := user.Name
		delete(server.OnlineMap, oldName)
		server.OnlineMap[newName] = user
		user.Name = newName
		server.MapLock.Unlock()

		user.Ch <- fmt.Sprintf("昵称修改成功，你现在的昵称是: %s", newName)
		server.BroadcastChannel <- fmt.Sprintf("【系统】用户 %s 改名为 %s", oldName, newName)
		return true

	case "/list":
		// 查看在线用户列表
		server.MapLock.RLock()
		onlineUsers := make([]string, 0, len(server.OnlineMap))
		for name := range server.OnlineMap {
			onlineUsers = append(onlineUsers, name)
		}
		server.MapLock.RUnlock()
		user.Ch <- fmt.Sprintf("在线用户: %s", strings.Join(onlineUsers, ", "))
		return true

	default:
		// 不是已知命令
		return false
	}
}

func (server *Server) BroadcastChanneler() {
	for msg := range server.BroadcastChannel {
		server.MapLock.RLock()
		for _, user := range server.OnlineMap {
			select {
			case user.Ch <- msg:
			default:
				// 用户通道已满或关闭，跳过
			}
		}
		server.MapLock.RUnlock()
	}
}

func (server *Server) Start() {
	//监听
	listen, err := net.Listen("tcp", fmt.Sprintf("%s:%d", server.Address, server.Port))
	if err != nil {
		fmt.Println("开启服务器失败")
		return
	}
	SuccessprintServer(server)
	defer listen.Close()
	go server.BroadcastChanneler()
	for {
		conn, err := listen.Accept()
		if err != nil {
			FailprintServer(server)
		}
		go server.Handlerconn(conn)
	}
}
