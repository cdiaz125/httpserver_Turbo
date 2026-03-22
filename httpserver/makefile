CC      = gcc
CFLAGS  = -O2 -Wall -Wextra -std=c11 -D_GNU_SOURCE
LDFLAGS = -lpthread
TARGET  = server
SRC     = server.c
 
.PHONY: all clean run bench
 
all: $(TARGET)
 
$(TARGET): $(SRC)
	$(CC) $(CFLAGS) -o $@ $^ $(LDFLAGS)
	@echo "Build OK  →  ./$(TARGET)"
 
# Quick smoke-test with curl
run: all
	HTTP_WEBROOT=./www ./$(TARGET) 8080 16
 
# Load test using Apache Bench (requires apache2-utils)
bench: all
	@echo "Starting server in background..."
	HTTP_WEBROOT=./www ./$(TARGET) 8080 16 &
	@sleep 0.3
	ab -n 50000 -c 200 -k http://127.0.0.1:8080/
	@pkill -f "./$(TARGET)" || true
 
clean:
	rm -f $(TARGET)
 