#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include "nlohmann/json.hpp"
using json = nlohmann::json;


static const int NUM_BACKENDS = 4;
static const int CONNECT_TIMEOUT_S = 2;        // LB -> backend connect()
static const int BACKEND_IO_TIMEOUT_S = 30;    // any recv/send on either socket
static const int CLIENT_HEADER_TIMEOUT_S = 5;  // client must send its header in this
static const size_t MAX_HEADER_LEN = 4096;


// Shared state
struct Backend {
    std::string ip;
    int port = 0;
    std::atomic<bool> healthy{true};        // B10: written by the health thread 
    std::atomic<int> queue_depth{0};        // B8:  written by the health thread 
    std::atomic<int> in_flight{0};          // B12: real-time state, updated per dispatch/completion
    std::atomic<long long> forwarded{0};    // B5:  requests dispatched to this backend
    std::atomic<long long> failed{0};       // exchanges that broke because of this backend
};
static Backend g_backends[NUM_BACKENDS];

static std::string g_lb_ip;
static int g_lb_port = 0;
static int g_health_interval_ms = 1000;

static volatile sig_atomic_t g_stop = 0;
static std::atomic<int> g_active{0};         // connections currently being handled
static std::atomic<long long> g_req_id{0};

// Logging (one mutex so lines from different threads never interleave)
static std::mutex g_log_mu;
static std::ofstream g_log;

static long long epoch_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

static void log_line(const std::string& s) {
    std::lock_guard<std::mutex> lk(g_log_mu);
    if (g_log.is_open()) g_log << epoch_ms() << " " << s << std::endl;
}


// Config parsing: every error must name the offending field
static bool bad_missing(const std::string& f) {
    std::cerr << "error: missing required field '" << f << "'" << std::endl;
    return false;
}
static bool bad_type(const std::string& f, const char* expected) {
    std::cerr << "error: field '" << f << "' has the wrong type (expected " << expected << ")" << std::endl;
    return false;
}
static std::string join_path(const std::string& p, const char* k) {
    return p.empty() ? std::string(k) : p + "." + k;
}

static bool get_int(const json& o, const std::string& path, const char* k, int& out, int lo, int hi) {
    std::string full = join_path(path, k);
    if (!o.is_object() || !o.contains(k)) return bad_missing(full);
    const json& v = o.at(k);
    if (!v.is_number_integer()) return bad_type(full, "integer");
    long long x = v.get<long long>();
    if (x < lo || x > hi) {
        std::cerr << "error: field '" << full << "' out of range (" << lo << ".." << hi << ")" << std::endl;
        return false;
    }
    out = (int)x;
    return true;
}

static bool get_str(const json& o, const std::string& path, const char* k, std::string& out) {
    std::string full = join_path(path, k);
    if (!o.is_object() || !o.contains(k)) return bad_missing(full);
    const json& v = o.at(k);
    if (!v.is_string()) return bad_type(full, "string");
    out = v.get<std::string>();
    return true;
}

static const json* get_obj(const json& o, const std::string& path, const char* k) {
    std::string full = join_path(path, k);
    if (!o.is_object() || !o.contains(k)) { bad_missing(full); return nullptr; }
    const json& v = o.at(k);
    if (!v.is_object()) { bad_type(full, "object"); return nullptr; }
    return &v;
}

static bool load_config(const std::string& path) {
    std::ifstream f(path);
    if (!f.is_open()) {
        std::cerr << "error: cannot open config file '" << path << "'" << std::endl;
        return false;
    }
    json j;
    try {
        j = json::parse(f);
    } catch (const json::parse_error& e) {
        std::cerr << "error: malformed JSON in '" << path << "': " << e.what() << std::endl;
        return false;
    }
    if (!j.is_object()) {
        std::cerr << "error: top level of '" << path << "' must be a JSON object" << std::endl;
        return false;
    }

    //server section
    const json* srv = get_obj(j, "", "server");
    if (!srv) 
        return false;
    std::string sip; int sport, sthreads, cthreads;
    if (!get_str(*srv, "server", "ip", sip)) 
        return false;
    if (!get_int(*srv, "server", "port", sport, 1, 65535)) 
        return false;
    if (!get_int(*srv, "server", "server_threads", sthreads, 1, 1024)) 
        return false;
    if (!get_int(*srv, "server", "client_threads", cthreads, 1, 1024)) 
        return false;

    const json* lb = get_obj(j, "", "load_balancer");
    if (!lb) 
        return false;
    if (!get_str(*lb, "load_balancer", "ip", g_lb_ip)) 
        return false;
    if (!get_int(*lb, "load_balancer", "port", g_lb_port, 1, 65535)) 
        return false;
    if (!get_int(*lb, "load_balancer", "health_interval_ms", g_health_interval_ms, 1, 600000)) 
        return false;

    if (!lb->contains("backends")) 
        return bad_missing("load_balancer.backends");
    const json& arr = lb->at("backends");
    if (!arr.is_array()) 
        return bad_type("load_balancer.backends", "array");
    if (arr.size() != (size_t)NUM_BACKENDS) {
        std::cerr << "error: field 'load_balancer.backends' must contain exactly "
                  << NUM_BACKENDS << " entries (found " << arr.size() << ")" << std::endl;
        return false;
    }
    for (int i = 0; i < NUM_BACKENDS; i++) {
        std::string p = "load_balancer.backends[" + std::to_string(i) + "]";
        if (!arr[i].is_object()) 
            return bad_type(p, "object");
        if (!get_str(arr[i], p, "ip", g_backends[i].ip)) 
            return false;
        if (!get_int(arr[i], p, "port", g_backends[i].port, 1, 65535)) 
            return false;
    }
    return true;
}

// Socket helpers
// MSG_NOSIGNAL: a write to a closed peer returns EPIPE instead of killing with SIGPIPE.
static bool send_all(int fd, const char* p, size_t n) {
    while (n > 0) {
        ssize_t s = send(fd, p, n, MSG_NOSIGNAL);
        if (s < 0) { 
            if (errno == EINTR) 
                continue; 
            return false; 
        }
        if (s == 0) 
            return false;
        p += s; n -= (size_t)s;
    }
    return true;
}
static bool send_str(int fd, const std::string& s) { return send_all(fd, s.data(), s.size()); }

// reads one '\n'-terminated line, one byte at a time so never swallow body bytes
// returns 1 = got a line, 0 = EOF / error / timeout, -1 = line too long.
static int recv_line(int fd, std::string& line) {
    line.clear();
    char c;
    while (true) {
        ssize_t r = recv(fd, &c, 1, 0);
        if (r < 0) { 
            if (errno == EINTR) 
                continue; 
            return 0; 
        }
        if (r == 0) 
            return 0;
        if (c == '\n') 
            return 1;
        line.push_back(c);
        if (line.size() > MAX_HEADER_LEN) 
            return -1;
    }
}

// Copy exactly n bytes src -> dst.
// Returns 0 = ok, -1 = the SOURCE side failed (recv), -2 = the DESTINATION side failed (send).
static int relay_n(int src, int dst, long long n) {
    char buf[8192];
    while (n > 0) {
        size_t want = (size_t)std::min<long long>((long long)sizeof(buf), n);
        ssize_t r = recv(src, buf, want, 0);
        if (r < 0) { 
            if (errno == EINTR) 
                continue; 
            return -1; 
        }
        if (r == 0) 
            return -1;
        if (!send_all(dst, buf, (size_t)r)) 
            return -2;
        n -= r;
    }
    return 0;
}

static int connect_backend(const Backend& b) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) 
        return -1;
    timeval ct{CONNECT_TIMEOUT_S, 0};
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &ct, sizeof(ct));  // bounds connect() on Linux
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)b.port);
    if (inet_pton(AF_INET, b.ip.c_str(), &a.sin_addr) != 1) { 
        close(fd); 
        return -1; 
    }
    if (connect(fd, (sockaddr*)&a, sizeof(a)) < 0) { 
        close(fd); 
        return -1; 
    }
    timeval io{BACKEND_IO_TIMEOUT_S, 0};
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &io, sizeof(io));
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &io, sizeof(io));
    return fd;
}

// RAII guards: every early return releases its fd / counter automatically
struct FdGuard {
    int fd;
    explicit FdGuard(int f) : fd(f) {}
    ~FdGuard() { if (fd >= 0) close(fd); }
    FdGuard(const FdGuard&) = delete;
    FdGuard& operator=(const FdGuard&) = delete;
};
struct InFlightGuard {
    Backend& b;
    explicit InFlightGuard(Backend& x) : b(x) { b.in_flight++; }
    ~InFlightGuard() { b.in_flight--; }
};

// Backend selection extension
static std::string g_algo = "rr";
static std::atomic<unsigned> g_rr_next{0};

static int pick_backend() {
    unsigned start = g_rr_next++;
    for (int i = 0; i < NUM_BACKENDS; i++) {
        int b = (int)((start + i) % NUM_BACKENDS);
        if (g_backends[b].healthy.load()) 
            return b;
    }
    return -1;  // nothing healthy
}

// One client exchange
static bool parse_nonneg(const std::string& s, long long& out) {
    if (s.empty() || s.size() > 15) 
        return false;
    for (char c : s) 
        if (c < '0' || c > '9') 
            return false;
    out = std::stoll(s);
    return true;
}

// writes one dispatch-log line when the exchange ends, whichever way it ends.
struct ReqLog {
    long long id; int backend; std::string op, name; long long bytes = 0;
    const char* outcome = "ok";
    ~ReqLog() {
        log_line("req=" + std::to_string(id) + " backend=" + std::to_string(backend) +
                 " op=" + op + " name=" + name + " bytes=" + std::to_string(bytes) +
                 " outcome=" + outcome);
    }
};

static void handle_connection(int cfd_raw) {
    FdGuard cfd(cfd_raw);

    timeval ht{CLIENT_HEADER_TIMEOUT_S, 0};
    setsockopt(cfd.fd, SOL_SOCKET, SO_RCVTIMEO, &ht, sizeof(ht));

    // read + parse the clients header 
    std::string hdr;
    int rc = recv_line(cfd.fd, hdr);
    if (rc == 0) 
        return;  // silent or vanished client, nothing to answer
    if (rc < 0) { 
        send_str(cfd.fd, "ERR header too long\n"); 
        return; 
    }

    std::istringstream iss(hdr);
    std::string op, name, lenstr, extra;
    iss >> op;
    long long put_len = 0;
    bool ok = false;
    if (op == "GET") {
        ok = (bool)(iss >> name) && !(iss >> extra);
    } else if (op == "PUT") {
        ok = (bool)(iss >> name >> lenstr) && !(iss >> extra) && parse_nonneg(lenstr, put_len);
    } else {
        send_str(cfd.fd, "ERR unsupported request\n");
        return;
    }
    if (!ok) { send_str(cfd.fd, "ERR malformed request\n"); return; }

    // body phase: the client may legitimately be slower than the header phase
    timeval bt{BACKEND_IO_TIMEOUT_S, 0};
    setsockopt(cfd.fd, SOL_SOCKET, SO_RCVTIMEO, &bt, sizeof(bt));

    ReqLog rl{g_req_id++, -1, op, name, put_len};

    //2. choose + connect to a backend 
    int b = pick_backend();
    if (b < 0) {
        rl.outcome = "no_backend";
        send_str(cfd.fd, "ERR no healthy backend\n");
        return;
    }
    rl.backend = b;
    Backend& B = g_backends[b];

    int bfd_raw = connect_backend(B);
    if (bfd_raw < 0) {
        B.failed++;
        rl.outcome = "connect_failed";
        send_str(cfd.fd, "ERR backend unreachable\n");  // nothing forwarded yet -> ERR allowed (B6)
        return;
    }
    FdGuard bfd(bfd_raw);
    B.forwarded++;                 // counted once the backend accepted the connection
    InFlightGuard inflight(B);     // decremented automatically on every exit path

    // 3. forward the header, read the first response line
    // state variable, tells has any response byte reached the client yet?
    bool response_started = false;

    if (!send_str(bfd.fd, hdr + "\n")) {
        B.failed++;
        rl.outcome = "backend_send_failed";
        send_str(cfd.fd, "ERR backend failed\n");
        return;
    }

    std::string first;
    if (recv_line(bfd.fd, first) != 1) {
        B.failed++;
        rl.outcome = "backend_died_before_response";
        send_str(cfd.fd, "ERR backend failed\n");   // still allowed: nothing forwarded yet
        return;
    }
    if (!send_str(cfd.fd, first + "\n")) { rl.outcome = "client_gone"; return; }
    response_started = true;

    if (first.rfind("OK ", 0) != 0) {  // backend answered ERR (or garbage): already relayed, done
        rl.outcome = "backend_err";
        return;
    }

    // 4. relay the body
    if (op == "GET") {
        long long n = 0;
        if (!parse_nonneg(first.substr(3), n)) { B.failed++; rl.outcome = "bad_backend_reply"; return; }
        rl.bytes = n;
        int r = relay_n(bfd.fd, cfd.fd, n);              // backend -> client
        if (r == -1) { B.failed++; rl.outcome = "backend_died_mid_body"; }
        else if (r == -2) rl.outcome = "client_gone";
        // response_started is true here: on failure simply close (the short read is the signal)
    } 
    else {  // PUT
        int r = relay_n(cfd.fd, bfd.fd, put_len);        // client -> backend
        if (r == -1) { 
            rl.outcome = "client_gone";
            return;
        }
        if (r == -2) { 
            B.failed++; rl.outcome = "backend_died_mid_body"; 
            return; 
        }
        std::string fin;
        if (recv_line(bfd.fd, fin) != 1) { 
            B.failed++; rl.outcome = "backend_died_before_confirm"; 
            return; 
        }
        send_str(cfd.fd, fin + "\n");
    }
    (void)response_started;  // kept to make the B6 rule explicit; every path above honours it
}





static void on_signal(int) { g_stop = 1; }

int main(int argc, char* argv[]) {
    std::string config_path = "config.json";
    std::string log_path = "lb.log";

    for (int i = 1; i < argc; i++) {
        std::string a = argv[i];
        auto need = [&](const char* flag) -> const char* {
            if (i + 1 >= argc) { std::cerr << "error: " << flag << " requires a value" << std::endl; exit(1); }
            return argv[++i];
        };
        if (a == "--config") config_path = need("--config");
        else if (a == "--algo") g_algo = need("--algo");
        else if (a == "--log") log_path = need("--log");
        else { std::cerr << "error: unknown flag '" << a << "'" << std::endl; return 1; }
    }
    if (g_algo != "rr") {
        std::cerr << "error: unknown --algo '" << g_algo << "' (supported: rr)" << std::endl;
        return 1;
    }
    if (!load_config(config_path)) return 1;

    g_log.open(log_path, std::ios::app);
    if (!g_log.is_open()) { std::cerr << "error: cannot open log file '" << log_path << "'" << std::endl; return 1; }

    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa{};
    sa.sa_handler = on_signal;           // no SA_RESTART, so select() returns EINTR
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) { perror("socket"); return 1; }
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)g_lb_port);
    if (inet_pton(AF_INET, g_lb_ip.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "error: invalid load_balancer.ip '" << g_lb_ip << "'" << std::endl;
        return 1;
    }
    if (bind(lfd, (sockaddr*)&addr, sizeof(addr)) < 0) { perror("bind"); return 1; }
    if (listen(lfd, SOMAXCONN) < 0) { perror("listen"); return 1; }

    std::cout << "LB listening on " << g_lb_ip << ":" << g_lb_port << " algo=" << g_algo << std::endl;
    for (int i = 0; i < NUM_BACKENDS; i++)
        std::cout << "  backend " << i << " -> " << g_backends[i].ip << ":" << g_backends[i].port << std::endl;

    // accept loop: select() with a timeout so the stop flag is noticed promptly
    while (!g_stop) {
        fd_set rf;
        FD_ZERO(&rf);
        FD_SET(lfd, &rf);
        timeval tv{0, 500000};
        int rv = select(lfd + 1, &rf, nullptr, nullptr, &tv);
        if (rv < 0) { if (errno == EINTR) continue; perror("select"); break; }
        if (rv == 0) continue;

        int cfd = accept(lfd, nullptr, nullptr);
        if (cfd < 0) {
            if (errno == EINTR || errno == ECONNABORTED || errno == EAGAIN) continue;
            perror("accept");
            break;
        }
        // Count BEFORE the thread exists, so shutdown can never miss an accepted connection.
        g_active++;
        try {
            std::thread([cfd] { handle_connection(cfd); g_active--; }).detach();
        } catch (...) {
            close(cfd);
            g_active--;
        }
    }

    // graceful shutdown (B5): stop accepting, let in-flight exchanges finish 
    close(lfd);
    std::cout << "\nShutting down, waiting for " << g_active.load() << " in-flight exchange(s)..." << std::endl;
    while (g_active.load() > 0) std::this_thread::sleep_for(std::chrono::milliseconds(50));

    long long total = 0;
    for (int i = 0; i < NUM_BACKENDS; i++) total += g_backends[i].forwarded.load();
    std::cout << "=== Load balancer summary ===" << std::endl;
    for (int i = 0; i < NUM_BACKENDS; i++) {
        std::cout << "backend " << i << " " << g_backends[i].ip << ":" << g_backends[i].port
                  << "  forwarded=" << g_backends[i].forwarded.load()
                  << "  failed=" << g_backends[i].failed.load() << std::endl;
    }
    std::cout << "total forwarded=" << total << std::endl;
    return 0;
}