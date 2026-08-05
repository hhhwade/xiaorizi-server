# 小日子同步服务器（Docker 部署，兼容 Koyeb / Render / Cloud Run / Zeabur 等平台）
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /xiaorizi-server .

FROM alpine:3.20
WORKDIR /app
COPY --from=build /xiaorizi-server /app/xiaorizi-server
VOLUME ["/app/data"]
EXPOSE 8080
# 云平台通过 $PORT 指定端口；本地/自托管默认 8080
CMD ["/app/xiaorizi-server"]
