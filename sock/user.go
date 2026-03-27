package main

import (
	"fmt"
	"net"
)

type User struct {
	Name string
	Addr string
	Ch   chan string
	Conn net.Conn
}

func NewUser(name string, conn net.Conn) *User {
	useraddr := conn.RemoteAddr().String()
	user := &User{
		Name: name,
		Addr: useraddr,
		Ch:   make(chan string, 10),
		Conn: conn,
	}

	go user.ListenMessage()

	return user
}

func (u *User) ListenMessage() {
	for msg := range u.Ch {
		_, err := u.Conn.Write([]byte(msg + "\n"))
		if err != nil {
			fmt.Printf("向 %s 发送消息失败: %v", u.Name, err)
			return // 退出 goroutine，用户将断开
		}
	}
}
