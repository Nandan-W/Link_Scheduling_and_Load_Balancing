#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>
#include <map>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/stat.h>
#include <dirent.h>
#include <csignal>
#include <chrono>

#include <queue>
#include <pthread.h>

#include "nlohmann/json.hpp"

using json = nlohmann::json;

// Global configuration
struct Config {
    std::string ip;
    int port;
    int server_threads;
    int client_threads;
    std::string sched_policy;
    int quantum;
    std::string file_dir;
    int packetization;
    std::string metrics_out;
};

Config g_config;
volatile sig_atomic_t running = 1;

// Utility functions

// Get current time in nanoseconds (CLOCK_MONOTONIC)
int64_t get_time_ns() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + (int64_t)ts.tv_nsec;
}

// Helper: Send all bytes
bool send_all(int fd, const char* buf, int n) {
    int total = 0;
    while (total < n) {
        int sent = send(fd, buf + total, n - total, 0);
        if (sent < 0) {
            perror("send");
            return false;
        }
        if (sent == 0) {
            return false;
        }
        total += sent;
    }
    return true;
}

// Helper: Receive exactly n bytes
bool recv_n(int fd, char* buf, int n) {
    int total = 0;
    while (total < n) {
        int received = recv(fd, buf + total, n - total, 0);
        if (received < 0) {
            perror("recv");
            return false;
        }
        if (received == 0) {
            return false;  
            // Connection closed
        }
        total += received;
    }
    return true;
}

// Helper: Receive until newline (for header)
bool recv_until_newline(int fd, std::string& line) {
    line.clear();
    char c;
    while (true) {
        int n = recv(fd, &c, 1, 0);
        if (n <= 0) {
            return false;
        }
        if (c == '\n') {
            return true;
        }
        line += c;
    }
}

// Configuration parsing

bool parse_config(const std::string& config_file) {
    try {
        std::ifstream file(config_file);
        if (!file.is_open()) {
            std::cerr << "error: cannot open config file '" << config_file << "'" << std::endl;
            return false;
        }
        
        json config;
        file >> config;
        
        // Validate server section
        if (!config.contains("server")) {
            std::cerr << "error: missing required field 'server'" << std::endl;
            return false;
        }
        
        json& server = config["server"];
        
        if (!server.contains("ip")) {
            std::cerr << "error: missing required field 'server.ip'" << std::endl;
            return false;
        }
        if (!server.contains("port")) {
            std::cerr << "error: missing required field 'server.port'" << std::endl;
            return false;
        }
        if (!server.contains("server_threads")) {
            std::cerr << "error: missing required field 'server.server_threads'" << std::endl;
            return false;
        }
        if (!server.contains("client_threads")) {
            std::cerr << "error: missing required field 'server.client_threads'" << std::endl;
            return false;
        }
        
        g_config.ip = server["ip"].get<std::string>();
        g_config.port = server["port"].get<int>();
        g_config.server_threads = server["server_threads"].get<int>();
        g_config.client_threads = server["client_threads"].get<int>();
        
        return true;
    } catch (const std::exception& e) {
        std::cerr << "error: invalid JSON in config file: " << e.what() << std::endl;
        return false;
    }
}

// Request parsing

struct Request {
    int client_fd;
    std::string op;           // "GET", "PUT", "HEALTH"
    std::string filename;
    int bytes;
    int64_t arrival_time;
    
    Request() : client_fd(-1), op(""), filename(""), bytes(0), arrival_time(0) {}
};


class SchedQueue {
    std::queue<Request> q;
    pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t cv = PTHREAD_COND_INITIALIZER;
public:
    void push(Request r) {
        pthread_mutex_lock(&lock);
        q.push(r);
        pthread_cond_signal(&cv);
        pthread_mutex_unlock(&lock);
    }
    bool pop(Request& r) {  // returns false on shutdown+empty
        pthread_mutex_lock(&lock);
        while (q.empty() && running) pthread_cond_wait(&cv, &lock);
        if (q.empty()) { pthread_mutex_unlock(&lock); return false; }
        r = q.front(); q.pop();
        pthread_mutex_unlock(&lock);
        return true;
    }
    int size() {
        pthread_mutex_lock(&lock);
        int s = q.size();
        pthread_mutex_unlock(&lock);
        return s;
    }
    void wake_all() { pthread_cond_broadcast(&cv); }  // for shutdown
};

SchedQueue g_queue;


// Parse the header line: "GET filename", "PUT filename bytes", "HEALTH"
Request parse_header(const std::string& header_line) {
    Request req;
    req.arrival_time = get_time_ns();
    
    std::istringstream iss(header_line);
    iss >> req.op;
    
    if (req.op == "GET") {
        iss >> req.filename;
        req.bytes = -1;  // Will get actual size from file
        return req;
    }
    else if (req.op == "PUT") {
        iss >> req.filename;
        iss >> req.bytes;
        if (!iss || req.bytes < 0) {
            req.op = "INVALID";
        }
        return req;
    }
    else if (req.op == "HEALTH") {
        req.bytes = -1;
        return req;
    }
    else {
        req.op = "INVALID";
        return req;
    }
}

// Validate filename: no "/" and not "." or ".."
bool validate_filename(const std::string& filename) {
    if (filename.empty()) return false;
    if (filename == "." || filename == "..") return false;
    if (filename.find('/') != std::string::npos) return false;
    return true;
}

// Request handling

void handle_get(int client_fd, const std::string& filename) {
    // Open and read file
    std::string filepath = g_config.file_dir + "/" + filename;
    
    std::ifstream file(filepath, std::ios::binary);
    if (!file.is_open()) {
        std::string err_msg = "ERR file not found\n";
        send_all(client_fd, err_msg.c_str(), err_msg.length());
        return;
    }
    
    // Get file size
    file.seekg(0, std::ios::end);
    int file_size = file.tellg();
    file.seekg(0, std::ios::beg);
    
    // Send OK with file size
    std::string response = "OK " + std::to_string(file_size) + "\n";
    if (!send_all(client_fd, response.c_str(), response.length())) {
        return;
    }
    
    // Send file contents in chunks
    const int CHUNK_SIZE = 4096;
    // 4KB
    char buffer[CHUNK_SIZE];
    while (file.good()) {
        file.read(buffer, CHUNK_SIZE);
        int bytes_read = file.gcount();
        if (bytes_read > 0) {
            if (!send_all(client_fd, buffer, bytes_read)) {
                return;
            }
        }
    }
    
    std::cout << "[GET] " << filename << " (size: " << file_size << " bytes)" << std::endl;
}

void handle_put(int client_fd, const std::string& filename, int bytes) {
    // Send OK to indicate readiness
    std::string response = "OK 0\n";
    if (!send_all(client_fd, response.c_str(), response.length())) {
        return;
    }
    
    // Receive file contents
    std::string filepath = g_config.file_dir + "/" + filename;
    std::ofstream file(filepath, std::ios::binary);
    if (!file.is_open()) {
        std::cerr << "Error: cannot write to " << filepath << std::endl;
        return;
    }
    
    int total_received = 0;
    const int CHUNK_SIZE = 4096;
    char buffer[CHUNK_SIZE];
    
    while (total_received < bytes) {
        int to_read = std::min(CHUNK_SIZE, bytes - total_received);
        if (!recv_n(client_fd, buffer, to_read)) {
            std::cerr << "Error: recv failed during PUT" << std::endl;
            return;
        }
        file.write(buffer, to_read);
        total_received += to_read;
    }
    
    file.close();
    
    // Send final OK
    response = "OK 0\n";
    send_all(client_fd, response.c_str(), response.length());
    
    std::cout << "[PUT] " << filename << " (size: " << bytes << " bytes)" << std::endl;
}

void handle_health(int client_fd, int queue_depth) {

    std::string response = "OK " + std::to_string(queue_depth) + "\n";
    send_all(client_fd, response.c_str(), response.length());
    
    std::cout << "[HEALTH] queue_depth=" << queue_depth << std::endl;
}


// ACCEPTOR SIDE: parse header only, enqueue, or answer HEALTH directly
void acceptor_handle(int client_fd) {
    struct timeval tv{5,0};
    setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    std::string header_line;
    if (!recv_until_newline(client_fd, header_line)) {
        close(client_fd);
        return;
    }

    Request req = parse_header(header_line);
    req.client_fd = client_fd;
    req.arrival_time = get_time_ns();

    if (req.op == "HEALTH") {
        handle_health(client_fd, g_queue.size());  // answered immediately, no queue
        close(client_fd);
        return;
    }
    if (req.op == "INVALID" ||
        ((req.op=="GET"||req.op=="PUT") && !validate_filename(req.filename))) {
        std::string e = "ERR invalid request\n";
        send_all(client_fd, e.c_str(), e.length());
        close(client_fd);
        return;
    }
    g_queue.push(req);  // admitted to scheduler queue
}

// WORKER SIDE: dequeue, serve, close
void* worker_thread(void* arg) {
    (void)arg;
    Request req;
    while (g_queue.pop(req)) {
        if (req.op == "GET") handle_get(req.client_fd, req.filename);
        else if (req.op == "PUT") handle_put(req.client_fd, req.filename, req.bytes);
        close(req.client_fd);
    }
    return nullptr;
}

// void handle_client(int client_fd) {
//     // Set receive timeout to 5 seconds
//     struct timeval tv;
//     tv.tv_sec = 5;
//     tv.tv_usec = 0;
//     setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    
//     // Receive header line (until newline)
//     std::string header_line;
//     if (!recv_until_newline(client_fd, header_line)) {
//         std::cerr << "Error: failed to receive header" << std::endl;
//         close(client_fd);
//         return;
//     }
    
//     std::cout << "Received: " << header_line << std::endl;
    
//     // Parse header
//     Request req = parse_header(header_line);
    
//     // Handle request
//     if (req.op == "INVALID") {
//         std::string err_msg = "ERR malformed request\n";
//         send_all(client_fd, err_msg.c_str(), err_msg.length());
//     }
//     else if (req.op == "GET") {
//         if (!validate_filename(req.filename)) {
//             std::string err_msg = "ERR invalid filename\n";
//             send_all(client_fd, err_msg.c_str(), err_msg.length());
//         } else {
//             handle_get(client_fd, req.filename);
//         }
//     }
//     else if (req.op == "PUT") {
//         if (!validate_filename(req.filename)) {
//             std::string err_msg = "ERR invalid filename\n";
//             send_all(client_fd, err_msg.c_str(), err_msg.length());
//         } else {
//             handle_put(client_fd, req.filename, req.bytes);
//         }
//     }
//     else if (req.op == "HEALTH") {
//         handle_health(client_fd);
//     }
    
//     close(client_fd);
// }



// Server main loop
void setup_signal_handlers() {
    signal(SIGINT, [](int) { running = 0; });
    signal(SIGTERM, [](int) { running = 0; });
}

int main(int argc, char* argv[]) {
    // Parse command-line arguments
    std::string config_file = "config.json";
    g_config.sched_policy = "fcfs";
    g_config.quantum = 0;
    g_config.file_dir = "./data";
    g_config.packetization = 1;
    g_config.metrics_out = "metrics.csv";
    
    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--config" && i + 1 < argc) {
            config_file = argv[++i];
        } else if (arg == "--sched" && i + 1 < argc) {
            g_config.sched_policy = argv[++i];
        } else if (arg == "--quantum" && i + 1 < argc) {
            g_config.quantum = std::stoi(argv[++i]);
        } else if (arg == "--file" && i + 1 < argc) {
            g_config.file_dir = argv[++i];
        } else if (arg == "--p" && i + 1 < argc) {
            g_config.packetization = std::stoi(argv[++i]);
        } else if (arg == "--metrics-out" && i + 1 < argc) {
            g_config.metrics_out = argv[++i];
        }
    }
    
    // Validate required arguments
    if (g_config.sched_policy.empty()) {
        std::cerr << "error: missing required flag '--sched'" << std::endl;
        return 1;
    }
    if (g_config.file_dir.empty()) {
        std::cerr << "error: missing required flag '--file'" << std::endl;
        return 1;
    }
    
    // Check if quantum is required in case of rr or drr
    if ((g_config.sched_policy == "rr" || g_config.sched_policy == "drr") && g_config.quantum == 0) {
        std::cerr << "error: --quantum is required for sched policy '" << g_config.sched_policy << "'" << std::endl;
        return 1;
    }
    if ((g_config.sched_policy == "fcfs" || g_config.sched_policy == "sjf") && g_config.quantum != 0) {
        std::cerr << "error: --quantum should not be used with sched policy '" << g_config.sched_policy << "'" << std::endl;
        return 1;
    }
    
    // Create file directory if it doesn't exist
    mkdir(g_config.file_dir.c_str(), 0755);
    
    // Parse config file
    if (!parse_config(config_file)) {
        return 1;
    }
    
    std::cout << "Server config:" << std::endl;
    std::cout << "  IP: " << g_config.ip << std::endl;
    std::cout << "  Port: " << g_config.port << std::endl;
    std::cout << "  Scheduling: " << g_config.sched_policy << std::endl;
    if (g_config.quantum > 0) {
        std::cout << "  Quantum: " << g_config.quantum << " bytes" << std::endl;
    }
    std::cout << "  File dir: " << g_config.file_dir << std::endl;
    std::cout << std::endl;
    
    setup_signal_handlers();
    
    // Create listening socket
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    if (listener < 0) {
        perror("socket");
        return 1;
    }
    
    // Allow reuse of address
    int reuse = 1;
    if (setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        perror("setsockopt SO_REUSEADDR");
        return 1;
    }
    
    // Bind to address
    struct sockaddr_in addr = {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(g_config.port);
    if (inet_pton(AF_INET, g_config.ip.c_str(), &addr.sin_addr) <= 0) {
        std::cerr << "Invalid IP address: " << g_config.ip << std::endl;
        return 1;
    }
    
    if (bind(listener, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        return 1;
    }
    
    // Listen for incoming connections
    if (listen(listener, SOMAXCONN) < 0) {
        perror("listen");
        return 1;
    }
    
    std::cout << "Listening on " << g_config.ip << ":" << g_config.port << std::endl;
    std::cout << "Press Ctrl+C to stop" << std::endl;
    std::cout << std::endl;

    // worker threads
    std::vector<pthread_t> workers(g_config.server_threads);
    for (auto& t : workers) pthread_create(&t, NULL, worker_thread, NULL);
    


    // Main loop accept connections and handle requests
    while (running) {
        struct sockaddr_in client_addr = {};
        socklen_t addr_len = sizeof(client_addr);
        
        // Accept incoming connection
        int client_fd = accept(listener, (struct sockaddr*)&client_addr, &addr_len);
        
        if (client_fd < 0) {
            if (running) {
                perror("accept");
            }
            break;
        }
        
        acceptor_handle(client_fd);

        // // Get client IP
        // char client_ip[INET_ADDRSTRLEN];
        // inet_ntop(AF_INET, &client_addr.sin_addr, client_ip, INET_ADDRSTRLEN);
        // int client_port = ntohs(client_addr.sin_port);
        
        // std::cout << "=== New connection from " << client_ip << ":" << client_port << " ===" << std::endl;
        
        // // Handle this client (single-threaded for now)
        // handle_client(client_fd);
        
        // std::cout << std::endl;
    }
    
    close(listener);
    g_queue.wake_all();
    // unblock workers waiting on empty queue

    for( auto &t: workers )
        pthread_join(t,NULL);

    std::cout << "Server stopped" << std::endl;
    return 0;
}
