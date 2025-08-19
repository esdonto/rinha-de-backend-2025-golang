FROM golang:1.24-alpine
WORKDIR /app
COPY . .
RUN go build
#CMD ["ls"]
#CMD ["go", "run", "."]