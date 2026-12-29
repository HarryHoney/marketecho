module news-fetcher

go 1.26.0

require (
	dao/golang v0.0.0-00010101000000-000000000000
	google.golang.org/protobuf v1.36.11
)

require github.com/rabbitmq/amqp091-go v1.10.0

require github.com/joho/godotenv v1.5.1

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/redis/go-redis/v9 v9.24.1 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)

replace example.com/dao => ../dao

replace dao/golang => ../dao/golang
