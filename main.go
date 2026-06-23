package main

import (
	"context"
	"fmt"
	"time"
)

type Event struct {
	Type string
	Data any
}

type EventHandler func(Event)

type EventLoop struct {
	queue    chan Event
	handlers map[string][]EventHandler
}

func NewEventLoop() *EventLoop {
	return &EventLoop{
		queue:    make(chan Event, 100),
		handlers: make(map[string][]EventHandler),
	}
}

func (el *EventLoop) On(eventType string, handler EventHandler) {
	el.handlers[eventType] = append(el.handlers[eventType], handler)
}

func (el *EventLoop) Emit(e Event) {
	el.queue <- e
}

func (el *EventLoop) Start(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				fmt.Println("Shutting down event loop...")
				return

			case event := <-el.queue:
				if handlers, ok := el.handlers[event.Type]; ok {
					for _, handler := range handlers {
						handler(event)
					}
				} else {
					fmt.Printf("[Dispatcher] unhandled event type: %s\n", event.Type)
				}
			}
		}
	}()
}

func main() {
	fmt.Println("Starting application...")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	loop := NewEventLoop()

	loop.On("user_login", func(e Event) {
		username := e.Data.(string)
		fmt.Printf("[Handler] Welcome to the server, %s!\n", username)
	})

	loop.On("chat_message", func(e Event) {
		msg := e.Data.(string)
		fmt.Printf("[Handler] New message received: %q\n", msg)
	})

	loop.Start(ctx)

	go func() {
		fmt.Println("[Producer] Simulating incoming traffic...")

		loop.Emit(Event{
			Type: "user_login",
			Data: "Alice",
		})
		time.Sleep(500 * time.Millisecond)

		loop.Emit(Event{
			Type: "chat_message",
			Data: "Hello everyone!",
		})
		time.Sleep(200 * time.Millisecond)

		loop.Emit(Event{
			Type: "user_login",
			Data: "Bob",
		})
		loop.Emit(Event{
			Type: "user_logout",
			Data: "Alice",
		})
	}()

	time.Sleep(2 * time.Second)
	fmt.Println("Initiating shutdown sequence...")
	cancel()

	time.Sleep(100 * time.Millisecond)
	fmt.Println("Application exited.")
}
