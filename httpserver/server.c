/*Christopher Diaz
 * Multi-Threaded HTTP Web Server
 * --------------------------------
 * 
 * Features:
 *   - Thread pool with configurable worker count
 *   - Mutex-protected task queue (producer/consumer)
 *   - Static file serving with MIME type detection
 *   - HTTP/1.1 Keep-Alive connections
 *   - Graceful shutdown via SIGINT/SIGTERM
 *   - Structured request/response logging
 *
 *
 *
 * Run:
 *   ./server [port] [thread_count] [webroot]
 *   ./server 8080 16 ./www
 */
 
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <fcntl.h>
#include <time.h>
#include <pthread.h>
#include <sys/stat.h>
#include <sys/sendfile.h>
#include <x86_64-linux-gnu/sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
 
/* ─── Configuration ──────────────────────────────────────────────────────── */
#define DEFAULT_PORT        8080
#define DEFAULT_THREADS     16
#define DEFAULT_WEBROOT     "./www"
#define QUEUE_CAPACITY      4096
#define RECV_BUFFER_SIZE    8192
#define SEND_BUFFER_SIZE    65536
#define MAX_HEADERS         64
#define PATH_MAX_LEN        1024
#define KEEP_ALIVE_TIMEOUT  30       /* seconds */
#define KEEP_ALIVE_MAX      100      /* max requests per connection */
#define SERVER_NAME         "TurboHTTPd/1.0"
 
/* ─── Globals ────────────────────────────────────────────────────────────── */
static volatile int g_running = 1;
static int          g_server_fd = -1;
 
/* ─── Atomic-style counters (guarded by stats_mutex) ────────────────────── */
static pthread_mutex_t  stats_mutex = PTHREAD_MUTEX_INITIALIZER;
static long long        g_total_requests = 0;
static long long        g_total_bytes_sent = 0;
static long long        g_active_connections = 0;
 
/* ─── Task Queue ─────────────────────────────────────────────────────────── */
typedef struct {
    int     client_fd;
    char    client_ip[INET_ADDRSTRLEN];
    int     client_port;
} task_t;
 
typedef struct {
    task_t          *buf;
    int             head, tail, size, capacity;
    pthread_mutex_t lock;
    pthread_cond_t  not_empty;
    pthread_cond_t  not_full;
    int             shutdown;
} task_queue_t;
 

static task_queue_t g_queue;
 
static int queue_init(task_queue_t *q, int capacity) {
    q->buf      = malloc(sizeof(task_t) * capacity);
    if (!q->buf) return -1;
    q->head     = q->tail = q->size = 0;
    q->capacity = capacity;
    q->shutdown = 0;
    pthread_mutex_init(&q->lock, NULL);
    pthread_cond_init(&q->not_empty, NULL);
    pthread_cond_init(&q->not_full,  NULL);
    return 0;
}
 
static void queue_destroy(task_queue_t *q) {
    pthread_mutex_lock(&q->lock);
    q->shutdown = 1;
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);
    pthread_mutex_unlock(&q->lock);

    free(q->buf);
}
 
/* Returns 0 on success, -1 if queue shutting down */
static int queue_push(task_queue_t *q, task_t *t) {
    pthread_mutex_lock(&q->lock);
    
    while (q->size == q->capacity && !q->shutdown)
        pthread_cond_wait(&q->not_full, &q->lock);
    if (q->shutdown) { pthread_mutex_unlock(&q->lock); return -1; }
    q->buf[q->tail] = *t;
    q->tail = (q->tail + 1) % q->capacity;
    q->size++;

    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);

    return 0;
}
 
static int queue_pop(task_queue_t *q, task_t *out) {
    pthread_mutex_lock(&q->lock);

    while (q->size == 0 && !q->shutdown)
        pthread_cond_wait(&q->not_empty, &q->lock);
    if (q->shutdown && q->size == 0) {
        pthread_mutex_unlock(&q->lock);
        return -1;
    }

    *out = q->buf[q->head];
    q->head = (q->head + 1) % q->capacity;
    q->size--;

    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);
    return 0;
}
 
/* ─── MIME types ─────────────────────────────────────────────────────────── */
typedef struct { const char *ext; const char *mime; } mime_entry_t;
 
static const mime_entry_t MIME_TABLE[] = {
    { "html", "text/html; charset=utf-8"       },
    { "htm",  "text/html; charset=utf-8"       },
    { "css",  "text/css"                        },
    { "js",   "application/javascript"          },
    { "json", "application/json"                },
    { "png",  "image/png"                       },
    { "jpg",  "image/jpeg"                      },
    { "jpeg", "image/jpeg"                      },
    { "gif",  "image/gif"                       },
    { "svg",  "image/svg+xml"                   },
    { "ico",  "image/x-icon"                    },
    { "txt",  "text/plain; charset=utf-8"       },
    { "pdf",  "application/pdf"                 },
    { "wasm", "application/wasm"                },
    { NULL,   "application/octet-stream"        },
};
 
static const char *get_mime(const char *path) {
    const char *dot = strrchr(path, '.');
    if (dot) {
        dot++;
        for (int i = 0; MIME_TABLE[i].ext; i++)
            if (strcasecmp(dot, MIME_TABLE[i].ext) == 0)
                return MIME_TABLE[i].mime;
    }


    return "application/octet-stream";
}
 
// ─── HTTP helpers ───────────────────────────────────────────────────────── 
static const char *status_text(int code) {
    switch (code) {
        case 200: return "OK";
        case 206: return "Partial Content";
        case 301: return "Moved Permanently";
        case 304: return "Not Modified";
        case 400: return "Bad Request";
        case 403: return "Forbidden";
        case 404: return "Not Found";
        case 405: return "Method Not Allowed";
        case 500: return "Internal Server Error";
        default:  return "Unknown";
    }
}
 
static void rfc1123_date(char *buf, size_t len) {
    time_t t = time(NULL);
    struct tm *gmt = gmtime(&t);

    strftime(buf, len, "%a, %d %b %Y %H:%M:%S GMT", gmt);
}
 
// Write (all) bytes, handling EINTR 
static ssize_t write_all(int fd, const void *buf, size_t n) {
    size_t written = 0;
    while (written < n) {
        ssize_t r = write(fd, (const char *)buf + written, n - written);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) break;
        written += (size_t)r;
    }

    return (ssize_t)written;
}
 
static void send_error(int fd, int code) {
    char date[64]; rfc1123_date(date, sizeof date);
    char body[256];

    int blen = snprintf(body, sizeof body,
        "<html><head><title>%d %s</title></head>"
        "<body><h1>%d %s</h1><hr><p>%s</p></body></html>\r\n",
        code, status_text(code), code, status_text(code), SERVER_NAME);
 
    char hdr[512];

    int hlen = snprintf(hdr, sizeof hdr,
        "HTTP/1.1 %d %s\r\n"
        "Server: %s\r\n"
        "Date: %s\r\n"
        "Content-Type: text/html; charset=utf-8\r\n"
        "Content-Length: %d\r\n"
        "Connection: close\r\n"
        "\r\n",
        code, status_text(code), SERVER_NAME, date, blen);
 
    write_all(fd, hdr, (size_t)hlen);
    write_all(fd, body, (size_t)blen);
}
 
/* ─── Request parser ─────────────────────────────────────────────────────── */
typedef struct {
    char method[16];
    char uri[PATH_MAX_LEN];
    char version[16];
    char headers[MAX_HEADERS][2][256];
    int  header_count;
    int  keep_alive;
    long content_length;
} http_request_t;
 
/* Returns 1 if complete request found, 0 if more data needed, -1 on error */
static int parse_request(const char *raw, size_t len, http_request_t *req) {
    /* Find end of headers */
    const char *hdr_end = memmem(raw, len, "\r\n\r\n", 4);
    if (!hdr_end) return 0; /* incomplete */
 
    memset(req, 0, sizeof *req);
 
    /* Parse request line */
    if (sscanf(raw, "%15s %1023s %15s", req->method, req->uri, req->version) != 3)
        return -1;
 
    /* Parse headers */
    const char *p = strchr(raw, '\n');
    if (!p) return -1;
    p++;
 
    while (p < hdr_end) {
        const char *eol = strstr(p, "\r\n");
        if (!eol || eol == p) break;
        if (req->header_count < MAX_HEADERS) {
            char line[512];
            size_t llen = (size_t)(eol - p);

            if (llen >= sizeof line) llen = sizeof line - 1;
            memcpy(line, p, llen);
            line[llen] = '\0';
            char *colon = strchr(line, ':');

            if (colon) {
                *colon = '\0';
                char *val = colon + 1;
                while (*val == ' ') val++;
                strncpy(req->headers[req->header_count][0], line, 255);
                strncpy(req->headers[req->header_count][1], val,  255);
                req->header_count++;
            }
        }
        p = eol + 2;
    }
 
    /* Determine keep-alive */
    if (strcasecmp(req->version, "HTTP/1.1") == 0)
        req->keep_alive = 1;

    for (int i = 0; i < req->header_count; i++) {
        if (strcasecmp(req->headers[i][0], "Connection") == 0) {
            req->keep_alive = (strcasecmp(req->headers[i][1], "keep-alive") == 0);
        }
        if (strcasecmp(req->headers[i][0], "Content-Length") == 0) {
            req->content_length = atol(req->headers[i][1]);
        }
    }
    return 1;
}
 
/* ─── Static file handler ────────────────────────────────────────────────── */
static long long serve_file(int client_fd, const char *webroot,
                            const char *uri, int method_is_head) {
    /* Sanitize path: strip query string, reject traversal */
    char clean_uri[PATH_MAX_LEN];
    strncpy(clean_uri, uri, sizeof clean_uri - 1);
    clean_uri[sizeof clean_uri - 1] = '\0';
    char *qs = strchr(clean_uri, '?');

    if (qs) *qs = '\0';
 
    if (strstr(clean_uri, "..")) { send_error(client_fd, 403); return 0; }
 
    /* Build filesystem path */
    char filepath[PATH_MAX_LEN * 2];
    int n = snprintf(filepath, sizeof filepath, "%s%s", webroot, clean_uri);
    if (n < 0 || n >= (int)sizeof filepath) { send_error(client_fd, 500); return 0; }
 
    struct stat st;
    if (stat(filepath, &st) < 0) {
        send_error(client_fd, 404);
        return 0;
    }
 
    /* Directory → try index.html */
    if (S_ISDIR(st.st_mode)) {
        char idx[PATH_MAX_LEN * 2 + 12];
        snprintf(idx, sizeof idx, "%s/index.html", filepath);

        if (stat(idx, &st) < 0) { send_error(client_fd, 404); return 0; }
        strncpy(filepath, idx, sizeof filepath - 1);
    }
 
    int fd = open(filepath, O_RDONLY);
    if (fd < 0) { send_error(client_fd, 403); return 0; }
 
    char date[64]; rfc1123_date(date, sizeof date);
    const char *mime = get_mime(filepath);
 
    /* Build response headers */
    char hdr[1024];
    int hlen = snprintf(hdr, sizeof hdr,
        "HTTP/1.1 200 OK\r\n"
        "Server: %s\r\n"
        "Date: %s\r\n"
        "Content-Type: %s\r\n"
        "Content-Length: %ld\r\n"
        "Accept-Ranges: bytes\r\n"
        "\r\n",
        SERVER_NAME, date, mime, (long)st.st_size);
 
    write_all(client_fd, hdr, (size_t)hlen);
 
    long long sent = 0;
    if (!method_is_head) {
        off_t offset = 0;
        long remaining = (long)st.st_size;
        while (remaining > 0) {
            ssize_t r = sendfile(client_fd, fd, &offset, (size_t)remaining);
            if (r <= 0) break;
            sent += r;
            remaining -= (int)r;
        }
    }
    close(fd);
    return sent + hlen;
}
 
/* ─── Connection handler ─────────────────────────────────────────────────── */
static void handle_connection(int client_fd, const char *client_ip) {
    /* Set socket timeouts */
    struct timeval tv = { .tv_sec = KEEP_ALIVE_TIMEOUT, .tv_usec = 0 };
    setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(client_fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
 
    /* TCP_NODELAY for lower latency */
    int yes = 1;
    setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);
 
    /* Configurable webroot via env */
    const char *webroot = getenv("HTTP_WEBROOT");
    if (!webroot) webroot = DEFAULT_WEBROOT;
 
    char buf[RECV_BUFFER_SIZE];
    size_t buf_len = 0;
    int req_count = 0;
 
    while (g_running && req_count < KEEP_ALIVE_MAX) {
        /* Read until we have a full request header */
        while (g_running) {
            ssize_t r = recv(client_fd, buf + buf_len,
                             sizeof(buf) - buf_len - 1, 0);
            if (r <= 0) goto done;
            buf_len += (size_t)r;
            buf[buf_len] = '\0';
            if (memmem(buf, buf_len, "\r\n\r\n", 4)) break;
            if (buf_len >= sizeof(buf) - 1) { send_error(client_fd, 400); goto done; }
        }
        if (!g_running) break;
 
        http_request_t req;
        int ret = parse_request(buf, buf_len, &req);
        if (ret <= 0) { send_error(client_fd, 400); break; }
 
        /* Only GET and HEAD supported */
        int is_head = (strcasecmp(req.method, "HEAD") == 0);
        if (strcasecmp(req.method, "GET") != 0 && !is_head) {
            send_error(client_fd, 405);
            break;
        }
 
        long long bytes = serve_file(client_fd, webroot, req.uri, is_head);
 
        /* Stats */
        pthread_mutex_lock(&stats_mutex);
        g_total_requests++;
        g_total_bytes_sent += bytes;
        pthread_mutex_unlock(&stats_mutex);
 
        req_count++;
 
        /* Logging */
        time_t now = time(NULL);
        struct tm *lt = localtime(&now);
        char ts[32];

        strftime(ts, sizeof ts, "%d/%b/%Y:%H:%M:%S", lt);

        printf("[%s] %s \"%s %s %s\" bytes=%lld ka=%d\n",
               ts, client_ip, req.method, req.uri, req.version, bytes, req.keep_alive);
        fflush(stdout);
 
        if (!req.keep_alive) break;
 
        /* Consume the request from the buffer */
        const char *end = (const char *)memmem(buf, buf_len, "\r\n\r\n", 4);
        if (end) {
            size_t consumed = (size_t)(end - buf) + 4 + (size_t)req.content_length;

            if (consumed > buf_len) consumed = buf_len;
            buf_len -= consumed;
            memmove(buf, buf + consumed, buf_len);
        } else {
            buf_len = 0;
        }
    }
 
done:
    close(client_fd);
 
    pthread_mutex_lock(&stats_mutex);
    g_active_connections--;
    pthread_mutex_unlock(&stats_mutex);
}
 
/* ─── Worker thread ──────────────────────────────────────────────────────── */
static void *worker_thread(void *arg) {
    (void)arg;
    task_t task;

    while (queue_pop(&g_queue, &task) == 0) {
        handle_connection(task.client_fd, task.client_ip);
    }
    return NULL;
}
 
/* ─── Stats thread ───────────────────────────────────────────────────────── */
static void *stats_thread(void *arg) {
    (void)arg;
    long long prev_reqs = 0, prev_bytes = 0;

    while (g_running) {
        sleep(5);
        pthread_mutex_lock(&stats_mutex);
        long long reqs  = g_total_requests;
        long long bytes = g_total_bytes_sent;
        long long conns = g_active_connections;
        pthread_mutex_unlock(&stats_mutex);
 
        long long rps  = (reqs  - prev_reqs)  / 5;
        long long mbps = (bytes - prev_bytes)  / 5 / 1024 / 1024;
        printf("[stats] req/s=%lld  active_conns=%lld  total_req=%lld  throughput=%lld MB/s\n",
               rps, conns, reqs, mbps);
        fflush(stdout);
        prev_reqs  = reqs;
        prev_bytes = bytes;
    }
    return NULL;
}
 
/* ─── Signal handler ─────────────────────────────────────────────────────── */
static void sig_handler(int sig) {
    (void)sig;
    g_running = 0;
    if (g_server_fd >= 0) close(g_server_fd);
}
 
/* ─── main ───────────────────────────────────────────────────────────────── */
int main(int argc, char *argv[]) {
    int port         = (argc > 1) ? atoi(argv[1]) : DEFAULT_PORT;
    int num_threads  = (argc > 2) ? atoi(argv[2]) : DEFAULT_THREADS;
    const char *root = (argc > 3) ? argv[3]       : DEFAULT_WEBROOT;
 
    setenv("HTTP_WEBROOT", root, 1);
 
    /* Signal setup */
    struct sigaction sa = { .sa_handler = sig_handler, .sa_flags = SA_RESTART };
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
 
    /* Create server socket */
    g_server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (g_server_fd < 0) { perror("socket"); return 1; }
 
    int yes = 1;
    setsockopt(g_server_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    setsockopt(g_server_fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof yes);
 
    /* Increase send/receive buffers */
    int bufsize = SEND_BUFFER_SIZE;
    setsockopt(g_server_fd, SOL_SOCKET, SO_SNDBUF, &bufsize, sizeof bufsize);
    setsockopt(g_server_fd, SOL_SOCKET, SO_RCVBUF, &bufsize, sizeof bufsize);
 
    struct sockaddr_in addr = {
        .sin_family      = AF_INET,
        .sin_port        = htons((uint16_t)port),
        .sin_addr.s_addr = INADDR_ANY,
    };
    if (bind(g_server_fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        perror("bind"); return 1;
    }
    if (listen(g_server_fd, 4096) < 0) {
        perror("listen"); return 1;
    }
 
    /* Init task queue */
    if (queue_init(&g_queue, QUEUE_CAPACITY) < 0) {
        fprintf(stderr, "Failed to init queue\n"); return 1;
    }
 
    /* Spawn thread pool */
    pthread_t *workers = malloc(sizeof(pthread_t) * (size_t)num_threads);
    for (int i = 0; i < num_threads; i++)
        pthread_create(&workers[i], NULL, worker_thread, NULL);
 
    /* Spawn stats thread */
    pthread_t stats_tid;
    pthread_create(&stats_tid, NULL, stats_thread, NULL);
 
    printf("\n"
           "  ████████╗██╗   ██╗██████╗ ██████╗  ██████╗\n"
           "     ██╔══╝██║   ██║██╔══██╗██╔══██╗██╔═══██╗\n"
           "     ██║   ██║   ██║██████╔╝██████╔╝██║   ██║\n"          //maybe change name later, ascii art made from website  <-
           "     ██║   ██║   ██║██╔══██╗██╔══██╗██║   ██║\n"
           "     ██║   ╚██████╔╝██║  ██║██████╔╝╚██████╔╝\n"
           "     ╚═╝    ╚═════╝ ╚═╝  ╚═╝╚═════╝  ╚═════╝\n"
           "  %s — Multi-Threaded HTTP Server\n\n"
           "  Listening  : http://0.0.0.0:%d\n"
           "  Web root   : %s\n"
           "  Threads    : %d workers\n"
           "  Queue cap  : %d tasks\n"
           "  Keep-Alive : %ds / %d req max\n\n",
           SERVER_NAME, port, root, num_threads,
           QUEUE_CAPACITY, KEEP_ALIVE_TIMEOUT, KEEP_ALIVE_MAX);
    fflush(stdout);
 
    /* Accept loop? */
    while (g_running) {
        struct sockaddr_in caddr;
        socklen_t clen = sizeof caddr;
        int cfd = accept(g_server_fd, (struct sockaddr *)&caddr, &clen);
        if (cfd < 0) {
            if (errno == EINTR || errno == EBADF) break;
            perror("accept");
            continue;
        }
 
        task_t task;
        task.client_fd   = cfd;
        task.client_port = ntohs(caddr.sin_port);
        inet_ntop(AF_INET, &caddr.sin_addr, task.client_ip, sizeof task.client_ip);
 
        pthread_mutex_lock(&stats_mutex);
        g_active_connections++;
        pthread_mutex_unlock(&stats_mutex);
 
        if (queue_push(&g_queue, &task) < 0) {
            close(cfd);
            pthread_mutex_lock(&stats_mutex);
            g_active_connections--;
            pthread_mutex_unlock(&stats_mutex);
        }
    }
 
    /* smoothish shutdown */
    printf("\n[server] Shutting down...\n");
    queue_destroy(&g_queue);
    for (int i = 0; i < num_threads; i++)
        pthread_join(workers[i], NULL);
 
    pthread_mutex_lock(&stats_mutex);
    printf("[server] Total requests served: %lld\n", g_total_requests);
    printf("[server] Total bytes sent:      %lld\n", g_total_bytes_sent);
    pthread_mutex_unlock(&stats_mutex);
 
    free(workers);
    pthread_mutex_destroy(&stats_mutex);
    return 0;
}