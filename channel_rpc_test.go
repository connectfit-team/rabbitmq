package rabbitmq

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeBroker 는 요청마다 조금 늦게 답하는 최소한의 AMQP 서버다. 답하기 전에 다음 요청이 오면 overlaps 를 센다.
type fakeBroker struct {
	overlaps, consumers atomic.Int32
}

func shortstr(s string) string { return string(rune(len(s))) + s }

func (b *fakeBroker) serve(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	if _, err := io.ReadFull(r, make([]byte, 8)); err != nil { // "AMQP" 0 0 9 1
		return
	}
	var writeMu sync.Mutex
	send := func(channel, class, method uint16, args string) {
		payload := binary.BigEndian.AppendUint16(nil, class)
		payload = append(binary.BigEndian.AppendUint16(payload, method), args...)
		frame := binary.BigEndian.AppendUint16([]byte{1}, channel)
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(payload)))
		writeMu.Lock()
		defer writeMu.Unlock()
		_, _ = conn.Write(append(append(frame, payload...), 0xCE))
	}
	send(0, 10, 10, "\x00\x09\x00\x00\x00\x00\x00\x00\x00\x05PLAIN\x00\x00\x00\x05en_US")

	var pending atomic.Int32
	replies := make(chan func(), 100)
	defer close(replies)
	go func() {
		for reply := range replies {
			time.Sleep(2 * time.Millisecond)
			pending.Add(-1)
			reply()
		}
	}()
	for {
		head := make([]byte, 7)
		if _, err := io.ReadFull(r, head); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(head[3:])+1)
		if _, err := io.ReadFull(r, body); err != nil {
			return
		}
		if head[0] != 1 {
			continue
		}
		ch, class, method := binary.BigEndian.Uint16(head[1:]), binary.BigEndian.Uint16(body), binary.BigEndian.Uint16(body[2:])
		args := ""
		switch [2]uint16{class, method} {
		case [2]uint16{10, 11}: // start-ok → tune
			send(0, 10, 30, "\x00\x00\x00\x02\x00\x00\x00\x00")
			continue
		case [2]uint16{10, 31}: // tune-ok
			continue
		case [2]uint16{10, 40}:
			args = shortstr("")
		case [2]uint16{20, 10}:
			args = "\x00\x00\x00\x00"
		case [2]uint16{50, 10}:
			args = shortstr("q") + "\x00\x00\x00\x00\x00\x00\x00\x00"
		case [2]uint16{60, 20}:
			b.consumers.Add(1)
			args = shortstr("c")
		case [2]uint16{60, 30}: // 취소한 consumer 이름을 그대로 돌려줘야 클라이언트가 소비를 끝낸다
			args = string(body[4 : 5+int(body[4])])
		}
		if pending.Add(1) > 1 {
			b.overlaps.Add(1)
		}
		replies <- func() { send(ch, class, method+1, args) }
	}
}

// 시작할 때 여러 고루틴이 한 클라이언트로 선언·바인딩·소비를 동시에 해도 연결이 끊기지 않아야 한다.
func TestConcurrentUseOfOneClient(t *testing.T) {
	const workers = 8
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	broker := &fakeBroker{}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go broker.serve(conn)
		}
	}()

	host, port, _ := net.SplitHostPort(ln.Addr().String())
	c := NewClient(WithHost(host), WithPort(port), WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}

	defer func() {
		cancel()
		if err := c.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	}()

	errs := make(chan error, workers*4)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		name := fmt.Sprintf("q%d", i)
		go func() {
			defer wg.Done()
			_, err := c.Consume(ctx, name, name)
			errs <- err
			_, err = c.QueueDeclare(name)
			errs <- err
			errs <- c.ExchangeDeclare(name)
			errs <- c.QueueBind(name, name, name)
		}()
	}
	go func() { wg.Wait(); close(errs) }()
	for err := range errs {
		if err != nil {
			t.Errorf("request failed: %v", err)
		}
	}
	for deadline := time.Now().Add(3 * time.Second); broker.consumers.Load() < workers && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	if got := broker.consumers.Load(); got != workers {
		t.Errorf("consumers started = %d, want %d", got, workers)
	}
	if got := broker.overlaps.Load(); got != 0 {
		t.Errorf("%d requests were sent before the previous one was answered, want 0", got)
	}
}
